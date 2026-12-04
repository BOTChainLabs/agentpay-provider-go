package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	agentpayprovider "github.com/BOTChainLabs/agentpay-provider-go"
)

type dynamicRequest struct {
	Units        int    `json:"units"`
	Prompt       string `json:"prompt"`
	Chunks       int    `json:"chunks,omitempty"`
	ChunkDelayMS int    `json:"chunk_delay_ms,omitempty"`
}

// Config 描述测试 Provider 所需的最小配置。
type Config struct {
	AgentPayBaseURL  string
	APIKey           string
	ProjectID        string
	FixedServiceID   string
	DynamicJSONSvcID string
	DynamicSSESvcID  string
	ResultNamespace  string
	UnitPriceAtomic  int64
	SSERenewInterval time.Duration
}

// Handlers 封装三条测试链路，便于 main 启动或单测注入。
type Handlers struct {
	FixedProvider       *agentpayprovider.Provider
	FixedFulfillment    agentpayprovider.FulfillmentOrchestrator
	DynamicJSONProvider *agentpayprovider.DynamicProvider
	DynamicJSONDigest   agentpayprovider.DigestFulfillmentOrchestrator
	DynamicSSEProvider  *agentpayprovider.DynamicProvider
	DynamicSSEDigest    agentpayprovider.DigestFulfillmentOrchestrator
}

// NewMux 注册固定价 BODY、动态 DIGEST JSON 与动态 DIGEST SSE 三条端点。
func NewMux(h Handlers) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})

	if h.FixedProvider != nil {
		mux.Handle("POST /v1/fixed/echo", h.FixedProvider.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			retry, ok := agentpayprovider.PaymentRetryFromContext(r.Context())
			if !ok {
				http.Error(w, "missing payment retry", http.StatusInternalServerError)
				return
			}
			outcome, err := h.FixedFulfillment.Execute(r.Context(), r, retry, func(_ context.Context, inv agentpayprovider.FulfillmentInvocation, req *http.Request) (agentpayprovider.FulfillmentResult, error) {
				payload, _ := json.Marshal(map[string]any{
					"mode":             "FIXED_PRICE+BODY",
					"payment_order_id": inv.PaymentOrderID,
					"request_hash":     inv.RequestHash,
				})
				header := make(http.Header)
				header.Set("Content-Type", "application/json")
				return agentpayprovider.FulfillmentResult{
					StatusCode: http.StatusOK,
					Header:     header,
					Body:       append(payload, '\n'),
				}, nil
			})
			if err != nil {
				writeFulfillmentError(w, err)
				return
			}
			writeOutcome(w, outcome)
		})))
	}

	if h.DynamicJSONProvider != nil {
		mux.Handle("POST /v1/dynamic/json", h.DynamicJSONProvider.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			retry, ok := agentpayprovider.PaymentRetryFromContext(r.Context())
			if !ok {
				http.Error(w, "missing payment retry", http.StatusInternalServerError)
				return
			}
			outcome, err := h.DynamicJSONDigest.ExecuteJSON(r.Context(), r, retry, func(_ context.Context, inv agentpayprovider.DigestFulfillmentInvocation, req *http.Request) (agentpayprovider.FulfillmentResult, error) {
				var body dynamicRequest
				_ = json.NewDecoder(req.Body).Decode(&body)
				payload, _ := json.Marshal(map[string]any{
					"mode":             "PER_REQUEST+DIGEST_JSON",
					"payment_order_id": inv.PaymentOrderID,
					"units":            body.Units,
					"prompt":           body.Prompt,
				})
				header := make(http.Header)
				header.Set("Content-Type", "application/json")
				return agentpayprovider.FulfillmentResult{
					StatusCode: http.StatusOK,
					Header:     header,
					Body:       append(payload, '\n'),
				}, nil
			})
			if err != nil {
				writeFulfillmentError(w, err)
				return
			}
			writeOutcome(w, outcome)
		})))
	}

	if h.DynamicSSEProvider != nil {
		mux.Handle("POST /v1/dynamic/sse", h.DynamicSSEProvider.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			retry, ok := agentpayprovider.PaymentRetryFromContext(r.Context())
			if !ok {
				http.Error(w, "missing payment retry", http.StatusInternalServerError)
				return
			}
			tw := &trackedWriter{ResponseWriter: w}
			outcome, err := h.DynamicSSEDigest.ExecuteSSE(r.Context(), tw, r, retry, func(ctx context.Context, inv agentpayprovider.DigestFulfillmentInvocation, req *http.Request, stream *agentpayprovider.DigestStreamWriter) error {
				var body dynamicRequest
				_ = json.NewDecoder(req.Body).Decode(&body)
				chunks := body.Chunks
				if chunks <= 0 {
					chunks = 3
				}
				delay := time.Duration(body.ChunkDelayMS) * time.Millisecond
				for i := 0; i < chunks; i++ {
					if err := ctx.Err(); err != nil {
						return err
					}
					if delay > 0 && i > 0 {
						select {
						case <-ctx.Done():
							return ctx.Err()
						case <-time.After(delay):
						}
					}
					line := fmt.Sprintf("event: delta\ndata: {\"order\":\"%s\",\"chunk\":%d}\n\n", inv.PaymentOrderID, i+1)
					if _, err := stream.Write([]byte(line)); err != nil {
						return err
					}
				}
				return nil
			})
			if err != nil {
				if tw.started {
					log.Printf("sse fulfillment aborted: %v", err)
					return
				}
				writeFulfillmentError(w, err)
				return
			}
			if outcome.FulfillmentPending {
				writePending(w, outcome)
			}
		})))
	}

	return mux
}

type trackedWriter struct {
	http.ResponseWriter
	started bool
}

func (w *trackedWriter) WriteHeader(code int) {
	w.started = true
	w.ResponseWriter.WriteHeader(code)
}

func (w *trackedWriter) Write(p []byte) (int, error) {
	w.started = true
	return w.ResponseWriter.Write(p)
}

func (w *trackedWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func makeUnitPricer(unitPriceAtomic int64) agentpayprovider.BusinessPricer {
	if unitPriceAtomic <= 0 {
		unitPriceAtomic = 10000
	}
	return func(_ context.Context, req *http.Request, _ agentpayprovider.RequestBinding) (string, error) {
		var body dynamicRequest
		if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
			return "", fmt.Errorf("invalid request json: %w", err)
		}
		if body.Units <= 0 {
			body.Units = 1
		}
		return strconv.FormatInt(int64(body.Units)*unitPriceAtomic, 10), nil
	}
}

// writePending 处理 SDK 返回的 FulfillmentPending：付款尚未确认（Settle 为 202/UNKNOWN 等），
// 业务未执行。按协议返回 202 + Retry-After，让 Payer 用同一签名重试；禁止 200 空体，
// 也禁止在没有 PAYMENT-RESPONSE 时交付业务结果。
func writePending(w http.ResponseWriter, outcome agentpayprovider.FulfillmentOutcome) {
	retryAfter := outcome.Payment.Settlement.RetryAfterSeconds
	if retryAfter <= 0 {
		retryAfter = 3
	}
	w.Header().Set("Retry-After", strconv.Itoa(retryAfter))
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(map[string]string{
		"status":           "SETTLEMENT_PENDING",
		"payment_order_id": outcome.Payment.Order.PaymentOrderID,
	})
}

func writeOutcome(w http.ResponseWriter, outcome agentpayprovider.FulfillmentOutcome) {
	if outcome.FulfillmentPending {
		writePending(w, outcome)
		return
	}
	if outcome.Payment.Settlement.PaymentResponse != "" {
		w.Header().Set(agentpayprovider.PaymentResponseHeader, outcome.Payment.Settlement.PaymentResponse)
	}
	for k, values := range outcome.Result.Header {
		for _, v := range values {
			w.Header().Add(k, v)
		}
	}
	status := outcome.Result.StatusCode
	if status == 0 {
		status = http.StatusOK
	}
	w.WriteHeader(status)
	_, _ = w.Write(outcome.Result.Body)
}

func writeFulfillmentError(w http.ResponseWriter, err error) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusBadGateway)
	_ = json.NewEncoder(w).Encode(map[string]string{
		"error": err.Error(),
	})
}

func main() {
	cfg := Config{
		AgentPayBaseURL:  strings.TrimSpace(os.Getenv("AGENTPAY_BASE_URL")),
		APIKey:           strings.TrimSpace(os.Getenv("AGENTPAY_API_KEY")),
		ProjectID:        strings.TrimSpace(os.Getenv("AGENTPAY_PROJECT_ID")),
		FixedServiceID:   strings.TrimSpace(os.Getenv("FIXED_SERVICE_ID")),
		DynamicJSONSvcID: strings.TrimSpace(os.Getenv("DYNAMIC_JSON_SERVICE_ID")),
		DynamicSSESvcID:  strings.TrimSpace(os.Getenv("DYNAMIC_SSE_SERVICE_ID")),
		ResultNamespace:  strings.TrimSpace(os.Getenv("RESULT_NAMESPACE")),
		UnitPriceAtomic:  10000,
		SSERenewInterval: 30 * time.Second,
	}
	// PROVIDER_KEY_FILE 优先：从文件读取 Provider API Key，避免把密钥放进进程环境变量。
	if keyFile := strings.TrimSpace(os.Getenv("PROVIDER_KEY_FILE")); keyFile != "" {
		raw, err := os.ReadFile(keyFile)
		if err != nil {
			log.Fatalf("读取 PROVIDER_KEY_FILE 失败（不打印内容）: %v", err)
		}
		cfg.APIKey = strings.TrimSpace(string(raw))
	}
	if cfg.AgentPayBaseURL == "" || cfg.APIKey == "" || cfg.ProjectID == "" {
		log.Fatal("AGENTPAY_BASE_URL, AGENTPAY_API_KEY (或 PROVIDER_KEY_FILE) and AGENTPAY_PROJECT_ID are required")
	}
	if cfg.ResultNamespace == "" {
		cfg.ResultNamespace = "agentpay-result://"
	}

	httpClient := &http.Client{Timeout: 30 * time.Second}
	paymentClient, err := agentpayprovider.NewHTTPPaymentOrderClient(cfg.AgentPayBaseURL, cfg.APIKey, httpClient)
	if err != nil {
		log.Fatalf("init payment client: %v", err)
	}
	fulfillmentClient := paymentClient
	resultStore := agentpayprovider.NewMemoryFulfillmentResultStore()
	keyBuilder := agentpayprovider.ResultCacheKeyBuilder{
		Namespace: cfg.ResultNamespace,
		ProjectID: cfg.ProjectID,
	}.Build

	var handlers Handlers
	if cfg.FixedServiceID != "" {
		fixedProvider, fixedCache, err := agentpayprovider.NewHTTPProvider(cfg.AgentPayBaseURL, cfg.FixedServiceID, httpClient)
		if err != nil {
			log.Fatalf("init fixed provider: %v", err)
		}
		handlers.FixedProvider = fixedProvider
		handlers.FixedFulfillment = agentpayprovider.FulfillmentOrchestrator{
			Payments: agentpayprovider.PaymentOrchestrator{
				Configs: fixedCache,
				Orders:  paymentClient,
			},
			Fulfillment:    fulfillmentClient,
			Results:        resultStore,
			ResultCacheKey: keyBuilder,
		}
	}

	pricer := makeUnitPricer(cfg.UnitPriceAtomic)
	if cfg.DynamicJSONSvcID != "" {
		dynProvider, dynCache, err := agentpayprovider.NewHTTPDynamicProvider(cfg.AgentPayBaseURL, cfg.DynamicJSONSvcID, cfg.APIKey, httpClient, pricer)
		if err != nil {
			log.Fatalf("init dynamic json provider: %v", err)
		}
		handlers.DynamicJSONProvider = dynProvider
		handlers.DynamicJSONDigest = agentpayprovider.DigestFulfillmentOrchestrator{
			Payments: agentpayprovider.PaymentOrchestrator{
				Configs: dynCache,
				// 动态报价 Settle 必须注入 Quotes（冻结 service_id / config_version / 资源 URL），否则返回 QUOTE_CLIENT_INVALID。
				Quotes: dynProvider.Quotes,
				Orders: paymentClient,
			},
			Fulfillment:     fulfillmentClient,
			Results:         resultStore,
			ResultKey:       keyBuilder,
			FulfillmentMode: agentpayprovider.FulfillmentModeDigest,
		}
	}

	if cfg.DynamicSSESvcID != "" {
		sseProvider, sseCache, err := agentpayprovider.NewHTTPDynamicProvider(cfg.AgentPayBaseURL, cfg.DynamicSSESvcID, cfg.APIKey, httpClient, pricer)
		if err != nil {
			log.Fatalf("init dynamic sse provider: %v", err)
		}
		handlers.DynamicSSEProvider = sseProvider
		handlers.DynamicSSEDigest = agentpayprovider.DigestFulfillmentOrchestrator{
			Payments: agentpayprovider.PaymentOrchestrator{
				Configs: sseCache,
				Quotes:  sseProvider.Quotes,
				Orders:  paymentClient,
			},
			Fulfillment:     fulfillmentClient,
			Results:         resultStore,
			ResultKey:       keyBuilder,
			FulfillmentMode: agentpayprovider.FulfillmentModeDigest,
			SSETerminator:   []byte("event: done\ndata: [DONE]\n\n"),
			RenewInterval:   cfg.SSERenewInterval,
		}
	}

	addr := strings.TrimSpace(os.Getenv("LISTEN_ADDR"))
	if addr == "" {
		addr = ":8089"
	}
	log.Printf("x402-test-provider listening on %s", addr)
	log.Fatal(http.ListenAndServe(addr, NewMux(handlers)))
}
