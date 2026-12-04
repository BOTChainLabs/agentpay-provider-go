package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	agentpayprovider "github.com/BOTChainLabs/agentpay-provider-go"
	"github.com/x402-foundation/x402/go/v2/types"
)

type fakeBackend struct {
	mu                 sync.Mutex
	serviceID          string
	configVersion      int
	pricingMode        string
	fulfillmentMode    string
	resourceURL        string
	pauseNewQuotes     bool
	pauseNewOrders     bool
	memQuotes          *agentpayprovider.MemoryQuoteClient
	orders             map[string]*fakeOrder
	settleCalls        atomic.Int64
	settlePending      atomic.Bool
	failNextStart      atomic.Bool
	storeCalls         atomic.Int64
	completeBodyCalls  atomic.Int64
	completeDigestCall atomic.Int64
	renewCalls         atomic.Int64
}

type fakeOrder struct {
	orderID          string
	paymentID        string
	quoteID          string
	fulfillmentMode  string
	paymentResponse  string
	fulfillmentState string
	resultCacheKey   string
	resultHash       string
	leaseToken       string
	leaseVersion     int64
	leaseExpiresAt   time.Time
}

func newFakeBackend(serviceID, pricingMode, fulfillmentMode, resourceURL string) *fakeBackend {
	return &fakeBackend{
		serviceID:       serviceID,
		configVersion:   1,
		pricingMode:     pricingMode,
		fulfillmentMode: fulfillmentMode,
		resourceURL:     resourceURL,
		memQuotes:       agentpayprovider.NewMemoryQuoteClient(),
		orders:          make(map[string]*fakeOrder),
	}
}

func (b *fakeBackend) Load(_ context.Context) (types.PaymentRequired, error) {
	cfg, err := b.LoadRuntimeConfig(context.Background())
	if err != nil {
		return types.PaymentRequired{}, err
	}
	return cfg.PaymentRequired, nil
}

func (b *fakeBackend) LoadRuntimeConfig(_ context.Context) (agentpayprovider.RuntimeConfig, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.pricingMode == agentpayprovider.PricingModePerRequest {
		return agentpayprovider.RuntimeConfig{
			ServiceID:       b.serviceID,
			ConfigVersion:   b.configVersion,
			PricingMode:     agentpayprovider.PricingModePerRequest,
			FulfillmentMode: b.fulfillmentMode,
			PaymentRequired: types.PaymentRequired{
				X402Version: 2,
				Resource:    &types.ResourceInfo{URL: b.resourceURL},
			},
			PaymentProfile: &agentpayprovider.PaymentProfile{
				Scheme:          "exact",
				Network:         "eip155:968",
				AssetAddress:    "0x00000000000000000000000000000000000000aa",
				ReceiverAddress: "0x00000000000000000000000000000000000000bb",
				TransferMethod:  "permit2",
				PaymentFlow:     "upfront",
			},
		}, nil
	}

	return agentpayprovider.RuntimeConfig{
		ServiceID:     b.serviceID,
		ConfigVersion: b.configVersion,
		PricingMode:   agentpayprovider.PricingModeFixedPrice,
		PaymentRequired: types.PaymentRequired{
			X402Version: 2,
			Resource:    &types.ResourceInfo{URL: b.resourceURL},
			Accepts: []types.PaymentRequirements{
				{
					Scheme:  "exact",
					Network: "eip155:968",
					Asset:   "0x00000000000000000000000000000000000000aa",
					PayTo:   "0x00000000000000000000000000000000000000bb",
					Amount:  "10000",
					Extra: map[string]any{
						"assetTransferMethod": "permit2",
						"paymentFlow":         "upfront",
						"serviceId":           b.serviceID,
						"configVersion":       b.configVersion,
					},
				},
			},
		},
	}, nil
}

func (b *fakeBackend) CreateQuote(ctx context.Context, input agentpayprovider.CreateQuoteInput) (agentpayprovider.AuthoritativeQuote, error) {
	b.mu.Lock()
	paused := b.pauseNewQuotes
	b.mu.Unlock()
	if paused {
		return agentpayprovider.AuthoritativeQuote{}, errors.New("service paused for new quotes")
	}
	return b.memQuotes.CreateQuote(ctx, input)
}

func (b *fakeBackend) GetQuote(ctx context.Context, quoteID string) (agentpayprovider.AuthoritativeQuote, error) {
	return b.memQuotes.GetQuote(ctx, quoteID)
}

func (b *fakeBackend) Prepare(_ context.Context, input agentpayprovider.PreparePaymentOrderInput) (agentpayprovider.PreparedPaymentOrder, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if existing, ok := b.orders[input.PaymentIdentifier]; ok {
		return agentpayprovider.PreparedPaymentOrder{
			PaymentOrderID: existing.orderID,
			ServiceID:      b.serviceID,
			ConfigVersion:  b.configVersion,
			PaymentStatus:  "PAID",
		}, nil
	}
	if b.pauseNewOrders {
		return agentpayprovider.PreparedPaymentOrder{}, errors.New("service paused for new orders")
	}
	orderID := fmt.Sprintf("ord_%s_%d", b.serviceID, len(b.orders)+1)
	leaseExp := time.Now().Add(time.Minute)
	order := &fakeOrder{
		orderID:          orderID,
		paymentID:        input.PaymentIdentifier,
		quoteID:          input.QuoteID,
		fulfillmentMode:  b.fulfillmentMode,
		paymentResponse:  base64.StdEncoding.EncodeToString([]byte(`{"success":true,"transaction":"0xabc123"}`)),
		fulfillmentState: "PENDING",
	}
	b.orders[input.PaymentIdentifier] = order
	return agentpayprovider.PreparedPaymentOrder{
		PaymentOrderID:           orderID,
		ServiceID:                b.serviceID,
		ConfigVersion:            b.configVersion,
		PaymentStatus:            "PREPARED",
		SettlementLeaseToken:     "lease_settle_1",
		SettlementLeaseAcquired:  true,
		SettlementLeaseExpiresAt: &leaseExp,
	}, nil
}

func (b *fakeBackend) Settle(_ context.Context, input agentpayprovider.SettlePaymentOrderInput) (agentpayprovider.SettlementResult, error) {
	b.settleCalls.Add(1)
	if b.settlePending.Load() {
		// 模拟 AgentPay 返回 202 / UNKNOWN（receipt 尚未可见）
		return agentpayprovider.SettlementResult{
			State:             agentpayprovider.SettlementPending,
			PaymentOrderID:    input.PaymentOrderID,
			PaymentStatus:     "SETTLING",
			CollectionStatus:  "UNKNOWN",
			RetryAfterSeconds: 2,
		}, nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, o := range b.orders {
		if o.orderID == input.PaymentOrderID {
			return agentpayprovider.SettlementResult{
				State:            agentpayprovider.SettlementConfirmed,
				PaymentOrderID:   o.orderID,
				PaymentStatus:    "PAID",
				CollectionStatus: "CONFIRMED",
				TransactionHash:  "0xabc123",
				PaymentResponse:  o.paymentResponse,
			}, nil
		}
	}
	return agentpayprovider.SettlementResult{}, errors.New("order not found")
}

func (b *fakeBackend) LoadConfirmedSettlement(_ context.Context, orderID string) (agentpayprovider.SettlementResult, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, o := range b.orders {
		if o.orderID == orderID {
			return agentpayprovider.SettlementResult{
				State:            agentpayprovider.SettlementConfirmed,
				PaymentOrderID:   o.orderID,
				PaymentStatus:    "PAID",
				CollectionStatus: "CONFIRMED",
				TransactionHash:  "0xabc123",
				PaymentResponse:  o.paymentResponse,
			}, nil
		}
	}
	return agentpayprovider.SettlementResult{}, errors.New("order not found")
}

func (b *fakeBackend) StartFulfillment(_ context.Context, input agentpayprovider.StartFulfillmentInput) (agentpayprovider.FulfillmentStartResult, error) {
	if b.failNextStart.CompareAndSwap(true, false) {
		return agentpayprovider.FulfillmentStartResult{}, errors.New("simulated transient failure before fulfillment starts")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, o := range b.orders {
		if o.orderID == input.PaymentOrderID {
			if o.fulfillmentState == "SUCCEEDED" {
				return agentpayprovider.FulfillmentStartResult{
					PaymentOrderID:    o.orderID,
					PaymentIdentifier: o.paymentID,
					InvocationID:      o.orderID,
					Status:            "SUCCEEDED",
					Reused:            true,
					ResultCacheKey:    o.resultCacheKey,
					ResultHash:        o.resultHash,
				}, nil
			}
			o.leaseVersion++
			o.leaseToken = fmt.Sprintf("fl_lease_%d", o.leaseVersion)
			o.leaseExpiresAt = time.Now().Add(2 * time.Second)
			o.fulfillmentState = "IN_PROGRESS"
			return agentpayprovider.FulfillmentStartResult{
				PaymentOrderID:    o.orderID,
				PaymentIdentifier: o.paymentID,
				InvocationID:      o.orderID,
				Status:            "IN_PROGRESS",
				LeaseToken:        o.leaseToken,
				LeaseExpiresAt:    o.leaseExpiresAt,
				AttemptCount:      int(o.leaseVersion),
				LeaseVersion:      o.leaseVersion,
			}, nil
		}
	}
	return agentpayprovider.FulfillmentStartResult{}, errors.New("order not found")
}

func (b *fakeBackend) StoreFulfillmentResult(_ context.Context, input agentpayprovider.StoreFulfillmentResultInput) (agentpayprovider.StoredFulfillmentResult, error) {
	b.storeCalls.Add(1)
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, o := range b.orders {
		if o.orderID == input.PaymentOrderID {
			o.resultCacheKey = input.ResultCacheKey
			sum := sha256.Sum256(input.Body)
			o.resultHash = hex.EncodeToString(sum[:])
			return agentpayprovider.StoredFulfillmentResult{
				PaymentOrderID: o.orderID,
				ResultCacheKey: o.resultCacheKey,
				ResultHash:     o.resultHash,
				ByteSize:       int64(len(input.Body)),
			}, nil
		}
	}
	return agentpayprovider.StoredFulfillmentResult{}, errors.New("order not found")
}

func (b *fakeBackend) CompleteFulfillment(_ context.Context, input agentpayprovider.CompleteFulfillmentInput) (agentpayprovider.CompletedFulfillment, error) {
	b.completeBodyCalls.Add(1)
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, o := range b.orders {
		if o.orderID == input.PaymentOrderID {
			o.fulfillmentState = "SUCCEEDED"
			return agentpayprovider.CompletedFulfillment{
				PaymentOrderID: o.orderID,
				Status:         "SUCCEEDED",
				ResultCacheKey: o.resultCacheKey,
				ResultHash:     o.resultHash,
			}, nil
		}
	}
	return agentpayprovider.CompletedFulfillment{}, errors.New("order not found")
}

func (b *fakeBackend) CompleteDigestFulfillment(_ context.Context, input agentpayprovider.CompleteDigestFulfillmentInput) (agentpayprovider.CompletedDigestFulfillment, error) {
	b.completeDigestCall.Add(1)
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, o := range b.orders {
		if o.orderID == input.PaymentOrderID {
			o.fulfillmentState = "SUCCEEDED"
			o.resultHash = input.ResultHash
			return agentpayprovider.CompletedDigestFulfillment{
				PaymentOrderID: o.orderID,
				Status:         "SUCCEEDED",
				ResultHash:     input.ResultHash,
			}, nil
		}
	}
	return agentpayprovider.CompletedDigestFulfillment{}, errors.New("order not found")
}

func (b *fakeBackend) RenewFulfillmentLease(_ context.Context, input agentpayprovider.RenewFulfillmentLeaseInput) (agentpayprovider.RenewedFulfillmentLease, error) {
	b.renewCalls.Add(1)
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, o := range b.orders {
		if o.orderID == input.PaymentOrderID {
			o.leaseExpiresAt = time.Now().Add(2 * time.Second)
			return agentpayprovider.RenewedFulfillmentLease{
				PaymentOrderID: o.orderID,
				LeaseToken:     o.leaseToken,
				LeaseExpiresAt: o.leaseExpiresAt,
				LeaseVersion:   o.leaseVersion,
			}, nil
		}
	}
	return agentpayprovider.RenewedFulfillmentLease{}, errors.New("order not found")
}

func (b *fakeBackend) FailFulfillment(_ context.Context, input agentpayprovider.FailFulfillmentInput) (agentpayprovider.FailedFulfillment, error) {
	return agentpayprovider.FailedFulfillment{
		PaymentOrderID: input.PaymentOrderID,
		Status:         "FAILED",
	}, nil
}

func encodeTestPaymentSignature(t *testing.T, req types.PaymentRequirements, sigHex string) string {
	t.Helper()
	payload := types.PaymentPayload{
		X402Version: 2,
		Accepted:    req,
		Payload: map[string]any{
			"signature": sigHex,
		},
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal payment payload: %v", err)
	}
	return base64.StdEncoding.EncodeToString(raw)
}

func decodePaymentRequired(t *testing.T, header string) types.PaymentRequired {
	t.Helper()
	raw, err := base64.StdEncoding.DecodeString(header)
	if err != nil {
		t.Fatalf("decode PAYMENT-REQUIRED: %v", err)
	}
	var pr types.PaymentRequired
	if err := json.Unmarshal(raw, &pr); err != nil {
		t.Fatalf("unmarshal PAYMENT-REQUIRED: %v", err)
	}
	return pr
}

func TestX402TestProvider_FixedBody_DynamicJSON_DynamicSSE_AndPauseRecovery(t *testing.T) {
	fixedBackend := newFakeBackend("svc_fixed_01", agentpayprovider.PricingModeFixedPrice, agentpayprovider.FulfillmentModeBody, "http://example.test/v1/fixed/echo")
	jsonBackend := newFakeBackend("svc_dyn_json_01", agentpayprovider.PricingModePerRequest, agentpayprovider.FulfillmentModeDigest, "http://example.test/v1/dynamic/json")
	sseBackend := newFakeBackend("svc_dyn_sse_01", agentpayprovider.PricingModePerRequest, agentpayprovider.FulfillmentModeDigest, "http://example.test/v1/dynamic/sse")

	fixedProvider, err := agentpayprovider.New(fixedBackend)
	if err != nil {
		t.Fatalf("new fixed provider: %v", err)
	}
	keyBuilder := agentpayprovider.ResultCacheKeyBuilder{
		Namespace: "agentpay-result://",
		ProjectID: "proj_x402_12",
	}.Build
	resultStore := agentpayprovider.NewMemoryFulfillmentResultStore()
	pricer := makeUnitPricer(10000)

	mux := NewMux(Handlers{
		FixedProvider: fixedProvider,
		FixedFulfillment: agentpayprovider.FulfillmentOrchestrator{
			Payments:       agentpayprovider.PaymentOrchestrator{Configs: fixedBackend, Orders: fixedBackend},
			Fulfillment:    fixedBackend,
			Results:        resultStore,
			ResultCacheKey: keyBuilder,
		},
		DynamicJSONProvider: &agentpayprovider.DynamicProvider{
			Configs: jsonBackend,
			Quotes:  jsonBackend,
			Price:   pricer,
		},
		DynamicJSONDigest: agentpayprovider.DigestFulfillmentOrchestrator{
			Payments:        agentpayprovider.PaymentOrchestrator{Configs: jsonBackend, Quotes: jsonBackend, Orders: jsonBackend},
			Fulfillment:     jsonBackend,
			Results:         resultStore,
			ResultKey:       keyBuilder,
			FulfillmentMode: agentpayprovider.FulfillmentModeDigest,
		},
		DynamicSSEProvider: &agentpayprovider.DynamicProvider{
			Configs: sseBackend,
			Quotes:  sseBackend,
			Price:   pricer,
		},
		DynamicSSEDigest: agentpayprovider.DigestFulfillmentOrchestrator{
			Payments:        agentpayprovider.PaymentOrchestrator{Configs: sseBackend, Quotes: sseBackend, Orders: sseBackend},
			Fulfillment:     sseBackend,
			Results:         resultStore,
			ResultKey:       keyBuilder,
			FulfillmentMode: agentpayprovider.FulfillmentModeDigest,
			SSETerminator:   []byte("event: done\ndata: [DONE]\n\n"),
			RenewInterval:   40 * time.Millisecond,
		},
	})

	srv := httptest.NewServer(mux)
	defer srv.Close()
	fixedBackend.resourceURL = srv.URL + "/v1/fixed/echo"
	jsonBackend.resourceURL = srv.URL + "/v1/dynamic/json"
	sseBackend.resourceURL = srv.URL + "/v1/dynamic/sse"

	// 1. 固定价 + BODY 回归 + 同单重试回放
	t.Run("fixed_price_body_regression_and_replay", func(t *testing.T) {
		resp402, err := http.Post(srv.URL+"/v1/fixed/echo", "application/json", strings.NewReader(`{"msg":"hi"}`))
		if err != nil {
			t.Fatalf("post fixed 402: %v", err)
		}
		errBody, _ := io.ReadAll(resp402.Body)
		_ = resp402.Body.Close()
		if resp402.StatusCode != http.StatusPaymentRequired {
			t.Fatalf("status = %d, want 402, body = %s", resp402.StatusCode, string(errBody))
		}
		pr := decodePaymentRequired(t, resp402.Header.Get(agentpayprovider.PaymentRequiredHeader))
		sig := encodeTestPaymentSignature(t, pr.Accepts[0], "0xfixedsig01")

		req1, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/fixed/echo", strings.NewReader(`{"msg":"hi"}`))
		req1.Header.Set("Content-Type", "application/json")
		req1.Header.Set(agentpayprovider.PaymentSignatureHeader, sig)
		resp1, err := http.DefaultClient.Do(req1)
		if err != nil {
			t.Fatalf("post fixed paid: %v", err)
		}
		body1, _ := io.ReadAll(resp1.Body)
		_ = resp1.Body.Close()
		if resp1.StatusCode != http.StatusOK {
			t.Fatalf("paid status = %d, body = %s", resp1.StatusCode, string(body1))
		}
		if resp1.Header.Get(agentpayprovider.PaymentResponseHeader) == "" {
			t.Fatalf("missing PAYMENT-RESPONSE header")
		}
		if fixedBackend.storeCalls.Load() != 1 || fixedBackend.completeBodyCalls.Load() != 1 {
			t.Fatalf("expected 1 store and 1 complete call, got store=%d complete=%d", fixedBackend.storeCalls.Load(), fixedBackend.completeBodyCalls.Load())
		}

		// 同签名重放：应直接回放缓存结果，不再次 Store/Complete
		req2, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/fixed/echo", strings.NewReader(`{"msg":"hi"}`))
		req2.Header.Set("Content-Type", "application/json")
		req2.Header.Set(agentpayprovider.PaymentSignatureHeader, sig)
		resp2, err := http.DefaultClient.Do(req2)
		if err != nil {
			t.Fatalf("post fixed replay: %v", err)
		}
		body2, _ := io.ReadAll(resp2.Body)
		_ = resp2.Body.Close()
		if resp2.StatusCode != http.StatusOK || !bytes.Equal(body1, body2) {
			t.Fatalf("replay mismatch: status=%d body1=%q body2=%q", resp2.StatusCode, string(body1), string(body2))
		}
		if fixedBackend.storeCalls.Load() != 1 {
			t.Fatalf("replay should not call StoreFulfillmentResult again")
		}
	})

	// 2. 逐请求 + DIGEST JSON
	t.Run("dynamic_digest_json", func(t *testing.T) {
		reqBody := `{"units":3,"prompt":"hello json"}`
		resp402, err := http.Post(srv.URL+"/v1/dynamic/json", "application/json", strings.NewReader(reqBody))
		if err != nil {
			t.Fatalf("post dynamic json 402: %v", err)
		}
		errBody, _ := io.ReadAll(resp402.Body)
		_ = resp402.Body.Close()
		if resp402.StatusCode != http.StatusPaymentRequired {
			t.Fatalf("status = %d, want 402, body = %s", resp402.StatusCode, string(errBody))
		}
		pr := decodePaymentRequired(t, resp402.Header.Get(agentpayprovider.PaymentRequiredHeader))
		if pr.Accepts[0].Amount != "30000" {
			t.Fatalf("dynamic amount = %s, want 30000", pr.Accepts[0].Amount)
		}
		quoteID, _ := pr.Accepts[0].Extra["quoteId"].(string)
		if quoteID == "" {
			t.Fatalf("missing extra.quoteId in dynamic 402")
		}

		sig := encodeTestPaymentSignature(t, pr.Accepts[0], "0xdynjsonsig01")
		reqPaid, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/dynamic/json", strings.NewReader(reqBody))
		reqPaid.Header.Set("Content-Type", "application/json")
		reqPaid.Header.Set(agentpayprovider.PaymentSignatureHeader, sig)
		reqPaid.Header.Set(agentpayprovider.QuoteIDHeader, quoteID)
		respPaid, err := http.DefaultClient.Do(reqPaid)
		if err != nil {
			t.Fatalf("post dynamic json paid: %v", err)
		}
		body, _ := io.ReadAll(respPaid.Body)
		_ = respPaid.Body.Close()
		if respPaid.StatusCode != http.StatusOK {
			t.Fatalf("paid status = %d, body = %s", respPaid.StatusCode, string(body))
		}
		if jsonBackend.storeCalls.Load() != 0 {
			t.Fatalf("DIGEST mode must never call StoreFulfillmentResult, got %d", jsonBackend.storeCalls.Load())
		}
		if jsonBackend.completeDigestCall.Load() != 1 {
			t.Fatalf("expected 1 CompleteDigestFulfillment call, got %d", jsonBackend.completeDigestCall.Load())
		}
		wantSum := sha256.Sum256(body)
		wantHash := hex.EncodeToString(wantSum[:])
		var gotHash string
		for _, o := range jsonBackend.orders {
			gotHash = o.resultHash
		}
		if gotHash != wantHash {
			t.Fatalf("digest mismatch: recorded=%s actual_sha256=%s", gotHash, wantHash)
		}

		// 3a. 演练：仅暂停新报价（pauseNewQuotes）
		//     - 无签名新请求被拒绝
		//     - 暂停前已拿到的有效报价，在未暂停新建单时仍可提交签名并完成
		preQuotedBody := `{"units":2,"prompt":"quoted-before-pause"}`
		respPreQ, err := http.Post(srv.URL+"/v1/dynamic/json", "application/json", strings.NewReader(preQuotedBody))
		if err != nil {
			t.Fatalf("post pre-quoted 402: %v", err)
		}
		_, _ = io.ReadAll(respPreQ.Body)
		_ = respPreQ.Body.Close()
		if respPreQ.StatusCode != http.StatusPaymentRequired {
			t.Fatalf("pre-quoted status = %d, want 402", respPreQ.StatusCode)
		}
		prPreQ := decodePaymentRequired(t, respPreQ.Header.Get(agentpayprovider.PaymentRequiredHeader))
		preQID, _ := prPreQ.Accepts[0].Extra["quoteId"].(string)

		jsonBackend.mu.Lock()
		jsonBackend.pauseNewQuotes = true
		jsonBackend.mu.Unlock()

		respPausedQuote, err := http.Post(srv.URL+"/v1/dynamic/json", "application/json", strings.NewReader(`{"units":2,"prompt":"new req"}`))
		if err != nil {
			t.Fatalf("post paused dynamic json: %v", err)
		}
		_ = respPausedQuote.Body.Close()
		if respPausedQuote.StatusCode == http.StatusPaymentRequired || respPausedQuote.StatusCode == http.StatusOK {
			t.Fatalf("paused quote service should reject unsigned request, got %d", respPausedQuote.StatusCode)
		}

		// 3b. 演练：暂停新建单（pauseNewOrders）+ 在途未完成订单恢复
		//     - 先为 in-flight 请求拿报价（临时恢复报价），并让首次 StartFulfillment 失败，使订单停留在 PAID + 未履约
		jsonBackend.mu.Lock()
		jsonBackend.pauseNewQuotes = false
		jsonBackend.mu.Unlock()

		inflightBody := `{"units":4,"prompt":"inflight-unfinished"}`
		respInflightQ, err := http.Post(srv.URL+"/v1/dynamic/json", "application/json", strings.NewReader(inflightBody))
		if err != nil {
			t.Fatalf("post inflight 402: %v", err)
		}
		_, _ = io.ReadAll(respInflightQ.Body)
		_ = respInflightQ.Body.Close()
		prInflight := decodePaymentRequired(t, respInflightQ.Header.Get(agentpayprovider.PaymentRequiredHeader))
		inflightQID, _ := prInflight.Accepts[0].Extra["quoteId"].(string)
		inflightSig := encodeTestPaymentSignature(t, prInflight.Accepts[0], "0xdyninflight01")

		// 首次带签名请求：Prepare + Settle 成功，但 StartFulfillment 失败，订单尚未完成履约
		settleBefore := jsonBackend.settleCalls.Load()
		completeBefore := jsonBackend.completeDigestCall.Load()
		jsonBackend.failNextStart.Store(true)

		reqInflight1, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/dynamic/json", strings.NewReader(inflightBody))
		reqInflight1.Header.Set("Content-Type", "application/json")
		reqInflight1.Header.Set(agentpayprovider.PaymentSignatureHeader, inflightSig)
		reqInflight1.Header.Set(agentpayprovider.QuoteIDHeader, inflightQID)
		respInflight1, err := http.DefaultClient.Do(reqInflight1)
		if err != nil {
			t.Fatalf("post inflight first attempt: %v", err)
		}
		_, _ = io.ReadAll(respInflight1.Body)
		_ = respInflight1.Body.Close()
		if respInflight1.StatusCode == http.StatusOK {
			t.Fatalf("expected first inflight attempt to fail before fulfillment completes")
		}
		if jsonBackend.settleCalls.Load() != settleBefore+1 {
			t.Fatalf("expected 1 settle call for inflight order, got %d", jsonBackend.settleCalls.Load()-settleBefore)
		}
		if jsonBackend.completeDigestCall.Load() != completeBefore {
			t.Fatalf("expected 0 complete digest calls while inflight order is unfinished")
		}

		// 现在打开 pauseNewOrders：
		// 1) 已拿到报价但未建单的 preQuotedBody 提交签名必须被拒绝，且不触发 Settle
		jsonBackend.mu.Lock()
		jsonBackend.pauseNewOrders = true
		jsonBackend.mu.Unlock()

		preQSig := encodeTestPaymentSignature(t, prPreQ.Accepts[0], "0xdynpreqblocked01")
		reqBlocked, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/dynamic/json", strings.NewReader(preQuotedBody))
		reqBlocked.Header.Set("Content-Type", "application/json")
		reqBlocked.Header.Set(agentpayprovider.PaymentSignatureHeader, preQSig)
		reqBlocked.Header.Set(agentpayprovider.QuoteIDHeader, preQID)
		respBlocked, err := http.DefaultClient.Do(reqBlocked)
		if err != nil {
			t.Fatalf("post pre-quoted signed request while new orders paused: %v", err)
		}
		_, _ = io.ReadAll(respBlocked.Body)
		_ = respBlocked.Body.Close()
		if respBlocked.StatusCode == http.StatusOK {
			t.Fatalf("expected new signed order to be rejected when pauseNewOrders=true")
		}
		if jsonBackend.settleCalls.Load() != settleBefore+1 {
			t.Fatalf("rejected new order must not trigger Settle")
		}

		// 2) 在途未完成订单（inflightBody）用原签名重试：
		//    应复用已 PAID 原单（不再次 Settle），按原 DIGEST 模式完成履约并交付 200
		reqInflight2, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/dynamic/json", strings.NewReader(inflightBody))
		reqInflight2.Header.Set("Content-Type", "application/json")
		reqInflight2.Header.Set(agentpayprovider.PaymentSignatureHeader, inflightSig)
		reqInflight2.Header.Set(agentpayprovider.QuoteIDHeader, inflightQID)
		respInflight2, err := http.DefaultClient.Do(reqInflight2)
		if err != nil {
			t.Fatalf("retry inflight unfinished order while paused: %v", err)
		}
		inflightRespBody, _ := io.ReadAll(respInflight2.Body)
		_ = respInflight2.Body.Close()
		if respInflight2.StatusCode != http.StatusOK {
			t.Fatalf("inflight unfinished order recovery failed: status=%d body=%s", respInflight2.StatusCode, string(inflightRespBody))
		}
		if jsonBackend.settleCalls.Load() != settleBefore+1 {
			t.Fatalf("inflight recovery must NOT call Settle again, got %d settle calls", jsonBackend.settleCalls.Load()-settleBefore)
		}
		if jsonBackend.completeDigestCall.Load() != completeBefore+1 {
			t.Fatalf("inflight recovery must complete via DIGEST mode, got %d complete calls", jsonBackend.completeDigestCall.Load()-completeBefore)
		}
		if jsonBackend.storeCalls.Load() != 0 {
			t.Fatalf("inflight DIGEST recovery must never call StoreFulfillmentResult")
		}
	})

	// 4. 逐请求 + DIGEST SSE（含自动续租）
	t.Run("dynamic_digest_sse_with_lease_renewal", func(t *testing.T) {
		reqBody := `{"units":2,"prompt":"hello sse","chunks":3,"chunk_delay_ms":55}`
		resp402, err := http.Post(srv.URL+"/v1/dynamic/sse", "application/json", strings.NewReader(reqBody))
		if err != nil {
			t.Fatalf("post dynamic sse 402: %v", err)
		}
		errBody, _ := io.ReadAll(resp402.Body)
		_ = resp402.Body.Close()
		if resp402.StatusCode != http.StatusPaymentRequired {
			t.Fatalf("status = %d, want 402, body = %s", resp402.StatusCode, string(errBody))
		}
		pr := decodePaymentRequired(t, resp402.Header.Get(agentpayprovider.PaymentRequiredHeader))
		quoteID, _ := pr.Accepts[0].Extra["quoteId"].(string)

		sig := encodeTestPaymentSignature(t, pr.Accepts[0], "0xdynssesig01")
		reqPaid, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/dynamic/sse", strings.NewReader(reqBody))
		reqPaid.Header.Set("Content-Type", "application/json")
		reqPaid.Header.Set(agentpayprovider.PaymentSignatureHeader, sig)
		reqPaid.Header.Set(agentpayprovider.QuoteIDHeader, quoteID)
		respPaid, err := http.DefaultClient.Do(reqPaid)
		if err != nil {
			t.Fatalf("post dynamic sse paid: %v", err)
		}
		streamBytes, _ := io.ReadAll(respPaid.Body)
		_ = respPaid.Body.Close()
		if respPaid.StatusCode != http.StatusOK {
			t.Fatalf("sse paid status = %d, body = %s", respPaid.StatusCode, string(streamBytes))
		}
		if respPaid.Header.Get(agentpayprovider.PaymentResponseHeader) == "" {
			t.Fatalf("missing PAYMENT-RESPONSE header on SSE response")
		}
		if !strings.HasSuffix(string(streamBytes), "event: done\ndata: [DONE]\n\n") {
			t.Fatalf("SSE stream missing terminator: %q", string(streamBytes))
		}
		if sseBackend.storeCalls.Load() != 0 {
			t.Fatalf("SSE DIGEST must never call StoreFulfillmentResult")
		}
		if sseBackend.renewCalls.Load() < 1 {
			t.Fatalf("expected at least 1 RenewFulfillmentLease call during SSE stream, got %d", sseBackend.renewCalls.Load())
		}
		if sseBackend.completeDigestCall.Load() != 1 {
			t.Fatalf("expected 1 CompleteDigestFulfillment call, got %d", sseBackend.completeDigestCall.Load())
		}
		wantSum := sha256.Sum256(streamBytes)
		wantHash := hex.EncodeToString(wantSum[:])
		var gotHash string
		for _, o := range sseBackend.orders {
			gotHash = o.resultHash
		}
		if gotHash != wantHash {
			t.Fatalf("SSE digest mismatch: recorded=%s actual_sha256=%s", gotHash, wantHash)
		}
	})
}

// TestX402TestProvider_PendingSettlementReturns202 回归：Settle 未确认（202/UNKNOWN）时，
// 测试 Provider 必须返回 202 + Retry-After，不得 200 空体、不得交付业务结果、不得写 PAYMENT-RESPONSE。
func TestX402TestProvider_PendingSettlementReturns202(t *testing.T) {
	jsonBackend := newFakeBackend("svc_dyn_json_pending", agentpayprovider.PricingModePerRequest, agentpayprovider.FulfillmentModeDigest, "http://example.test/v1/dynamic/json")
	resultStore := agentpayprovider.NewMemoryFulfillmentResultStore()
	keyBuilder := agentpayprovider.ResultCacheKeyBuilder{
		Namespace: "agentpay-result://",
		ProjectID: "proj_x402_12",
	}.Build
	mux := NewMux(Handlers{
		DynamicJSONProvider: &agentpayprovider.DynamicProvider{
			Configs: jsonBackend,
			Quotes:  jsonBackend,
			Price:   makeUnitPricer(10000),
		},
		DynamicJSONDigest: agentpayprovider.DigestFulfillmentOrchestrator{
			Payments:        agentpayprovider.PaymentOrchestrator{Configs: jsonBackend, Quotes: jsonBackend, Orders: jsonBackend},
			Fulfillment:     jsonBackend,
			Results:         resultStore,
			ResultKey:       keyBuilder,
			FulfillmentMode: agentpayprovider.FulfillmentModeDigest,
		},
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	jsonBackend.resourceURL = srv.URL + "/v1/dynamic/json"

	reqBody := `{"units":2,"prompt":"pending"}`
	resp402, err := http.Post(srv.URL+"/v1/dynamic/json", "application/json", strings.NewReader(reqBody))
	if err != nil {
		t.Fatalf("post 402: %v", err)
	}
	_, _ = io.ReadAll(resp402.Body)
	_ = resp402.Body.Close()
	if resp402.StatusCode != http.StatusPaymentRequired {
		t.Fatalf("status = %d, want 402", resp402.StatusCode)
	}
	pr := decodePaymentRequired(t, resp402.Header.Get(agentpayprovider.PaymentRequiredHeader))
	sig := encodeTestPaymentSignature(t, pr.Accepts[0], "0xpendingsig01")

	quoteID, _ := pr.Accepts[0].Extra["quoteId"].(string)
	if quoteID == "" {
		t.Fatalf("missing extra.quoteId in dynamic 402")
	}

	jsonBackend.settlePending.Store(true)
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/dynamic/json", strings.NewReader(reqBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(agentpayprovider.PaymentSignatureHeader, sig)
	req.Header.Set(agentpayprovider.QuoteIDHeader, quoteID)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("post paid pending: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("pending status = %d, want 202, body = %s", resp.StatusCode, string(body))
	}
	if resp.Header.Get("Retry-After") != "2" {
		t.Fatalf("Retry-After = %q, want 2", resp.Header.Get("Retry-After"))
	}
	if resp.Header.Get(agentpayprovider.PaymentResponseHeader) != "" {
		t.Fatalf("pending response must not carry PAYMENT-RESPONSE")
	}
	if bytes.Contains(body, []byte("units")) || bytes.Contains(body, []byte("result_hash")) {
		t.Fatalf("pending response must not deliver business payload: %s", string(body))
	}
	if jsonBackend.storeCalls.Load() != 0 || jsonBackend.completeDigestCall.Load() != 0 {
		t.Fatalf("pending settlement must not fulfill: store=%d completeDigest=%d", jsonBackend.storeCalls.Load(), jsonBackend.completeDigestCall.Load())
	}
}

func TestHTTPPaymentOrderClientCompleteDigestPayloadMatchesContract(t *testing.T) {
	var captured map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || !strings.HasSuffix(r.URL.Path, ":complete-digest-fulfillment") {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		if err := json.NewDecoder(r.Body).Decode(&captured); err != nil {
			t.Errorf("decode request body: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":{"payment_order_id":"ord_contract_1","fulfillment_status":"SUCCEEDED","result_hash":"7dd327820683627fccd8ebf848aa0b5773ee6484e0f7b7358928f129f0ea6dc7","finished_at":"2026-12-03T00:00:00Z"}}`))
	}))
	defer srv.Close()

	client, err := agentpayprovider.NewHTTPPaymentOrderClient(srv.URL, "ap_live_test_key", srv.Client())
	if err != nil {
		t.Fatalf("new http payment order client: %v", err)
	}
	_, err = client.CompleteDigestFulfillment(context.Background(), agentpayprovider.CompleteDigestFulfillmentInput{
		PaymentOrderID: "ord_contract_1",
		LeaseToken:     "fl_lease_contract_01",
		ResultHash:     "7dd327820683627fccd8ebf848aa0b5773ee6484e0f7b7358928f129f0ea6dc7",
		IdempotencyKey: "idem_contract_01",
	})
	if err != nil {
		t.Fatalf("CompleteDigestFulfillment: %v", err)
	}
	if len(captured) != 2 {
		t.Fatalf("expected exactly 2 fields in complete-digest-fulfillment payload, got %v", captured)
	}
	if captured["fulfillment_lease_token"] != "fl_lease_contract_01" {
		t.Fatalf("fulfillment_lease_token = %v, want fl_lease_contract_01", captured["fulfillment_lease_token"])
	}
	if captured["result_hash"] != "7dd327820683627fccd8ebf848aa0b5773ee6484e0f7b7358928f129f0ea6dc7" {
		t.Fatalf("result_hash = %v", captured["result_hash"])
	}
}
