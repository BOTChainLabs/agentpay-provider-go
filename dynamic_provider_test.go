package agentpayprovider

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/x402-foundation/x402/go/v2/types"
)

func TestDynamicProviderChallengeUsesQuoteNotRuntimeAmount(t *testing.T) {
	quotes := NewMemoryQuoteClient()
	quoteTime := time.Date(2026, 11, 30, 20, 0, 0, 123456000, time.FixedZone("UTC+8", 8*60*60))
	quotes.Now = func() time.Time { return quoteTime }
	config := orchestrationConfig()
	config.PaymentRequired.Accepts[0].Amount = "1" // 当前 Runtime Config 金额不得进入动态 402
	provider := DynamicProvider{
		Configs: runtimeConfigLoaderFunc(func(context.Context) (RuntimeConfig, error) { return config, nil }),
		Quotes:  quotes,
		Binder:  RequestBinder{},
		Now:     func() time.Time { return quoteTime.Add(7 * time.Second) },
		Price: func(context.Context, *http.Request, RequestBinding) (string, error) {
			return "250000", nil
		},
	}
	for _, ttl := range []time.Duration{75 * time.Second, 5 * time.Minute} {
		t.Run(ttl.String(), func(t *testing.T) {
			quotes.TTL = ttl
			request := httptest.NewRequest(http.MethodPost, "https://provider.example/research", strings.NewReader(`{"budget":"high"}`))
			request.Header.Set("Content-Type", "application/json")
			recorder := httptest.NewRecorder()
			provider.Middleware(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
				t.Fatal("next must not run on unpaid challenge")
			})).ServeHTTP(recorder, request)
			response := recorder.Result()
			defer response.Body.Close()
			if response.StatusCode != http.StatusPaymentRequired {
				t.Fatalf("status=%d body=%s", response.StatusCode, recorder.Body.String())
			}
			raw, err := base64.StdEncoding.DecodeString(response.Header.Get(PaymentRequiredHeader))
			if err != nil {
				t.Fatal(err)
			}
			var required types.PaymentRequired
			if err := json.Unmarshal(raw, &required); err != nil {
				t.Fatal(err)
			}
			if required.Accepts[0].Amount != "250000" {
				t.Fatalf("dynamic challenge must use quoted amount, got %q", required.Accepts[0].Amount)
			}
			quoteID, _ := required.Accepts[0].Extra[QuoteIDExtraKey].(string)
			if quoteID == "" || required.Accepts[0].Extra[Permit2NonceExtraKey] == nil {
				t.Fatalf("challenge missing quote binding extras: %+v", required.Accepts[0].Extra)
			}
			quote, err := quotes.GetQuote(request.Context(), quoteID)
			if err != nil {
				t.Fatal(err)
			}
			if got, want := response.Header.Get("X-AgentPay-Quote-Expires-At"), quote.ExpiresAt.UTC().Format(time.RFC3339Nano); got != want {
				t.Fatalf("quote %s expiry header = %q, want %q", quoteID, got, want)
			}
			body, err := io.ReadAll(request.Body)
			if err != nil || string(body) != `{"budget":"high"}` {
				t.Fatalf("challenge must restore body: %q err=%v", body, err)
			}
		})
	}
}

type scriptedQuoteClient struct {
	create AuthoritativeQuote
	err    error
}

func (s scriptedQuoteClient) CreateQuote(context.Context, CreateQuoteInput) (AuthoritativeQuote, error) {
	if s.err != nil {
		return AuthoritativeQuote{}, s.err
	}
	return cloneAuthoritativeQuote(s.create), nil
}

func (s scriptedQuoteClient) GetQuote(context.Context, string) (AuthoritativeQuote, error) {
	return AuthoritativeQuote{}, ErrQuoteNotFound
}

func TestDynamicProviderRejectsMismatchedOrExpiredQuoteBeforeChallenge(t *testing.T) {
	config := orchestrationConfig()
	bindingReq := httptest.NewRequest(http.MethodPost, "https://provider.example/research", strings.NewReader(`{"budget":"high"}`))
	bindingReq.Header.Set("Content-Type", "application/json")
	binding, err := (RequestBinder{}).Bind(bindingReq, config.ServiceID, config.ConfigVersion, config.PaymentRequired.Resource.URL)
	if err != nil {
		t.Fatal(err)
	}
	goodInput := CreateQuoteInput{
		ServiceID: config.ServiceID, ConfigVersion: config.ConfigVersion, Method: http.MethodPost,
		ResourceURL: config.PaymentRequired.Resource.URL, RequestHash: binding.RequestHash,
		RequestHashVersion: requestHashVersionV1, AmountAtomic: "250000", PaymentTemplate: config.PaymentRequired,
	}
	required, err := buildQuotedPaymentRequired(goodInput, "qt_scripted")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	base := AuthoritativeQuote{
		QuoteID: "qt_scripted", ServiceID: config.ServiceID, ConfigVersion: config.ConfigVersion,
		AmountAtomic: "250000", ExpiresAt: now.Add(time.Minute), RequestHash: binding.RequestHash,
		ResourceURL: config.PaymentRequired.Resource.URL, PaymentRequired: required,
	}

	for _, tc := range []struct {
		name   string
		change func(*AuthoritativeQuote)
		code   Code
	}{
		{
			name:   "amount mismatch",
			change: func(quote *AuthoritativeQuote) { quote.PaymentRequired.Accepts[0].Amount = "1" },
			code:   CodeQuoteBindingMismatch,
		},
		{
			name:   "expired",
			change: func(quote *AuthoritativeQuote) { quote.ExpiresAt = now },
			code:   CodeQuoteExpired,
		},
		{
			name:   "missing expiry",
			change: func(quote *AuthoritativeQuote) { quote.ExpiresAt = time.Time{} },
			code:   CodeQuoteClientInvalid,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			quote := cloneAuthoritativeQuote(base)
			tc.change(&quote)
			provider := DynamicProvider{
				Configs: runtimeConfigLoaderFunc(func(context.Context) (RuntimeConfig, error) { return config, nil }),
				Quotes:  scriptedQuoteClient{create: quote},
				Binder:  RequestBinder{},
				Now:     func() time.Time { return now },
				Price:   func(context.Context, *http.Request, RequestBinding) (string, error) { return "250000", nil },
			}
			recorder := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "https://provider.example/research", strings.NewReader(`{"budget":"high"}`))
			req.Header.Set("Content-Type", "application/json")
			provider.Middleware(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
				t.Fatal("next must not run")
			})).ServeHTTP(recorder, req)
			assertErrorCode(t, recorder, http.StatusBadRequest, tc.code, false)
			if got := recorder.Result().Header.Get(QuoteExpiresAtHeader); got != "" {
				t.Fatalf("unexpected quote expiry on error: %q", got)
			}
		})
	}
}

func TestDynamicProviderFirstChallengeFromPerRequestRuntimeConfig(t *testing.T) {
	document := map[string]any{
		"x402Version": 2, "service_id": "svc_1", "config_version": 7,
		"etag": `"per-request-dyn"`, "resource": map[string]any{"url": "https://provider.example/research"},
		"accepts": []any{}, "http_method": "POST", "settlement_timing": "SETTLE_BEFORE_RELEASE",
		"effective_at": time.Now().UTC().Format(time.RFC3339), "ttl_seconds": 30, "max_stale_seconds": 120,
		"pricing_mode": "PER_REQUEST", "fulfillment_mode": "BODY",
		"payment_profile": map[string]any{
			"scheme": "exact", "network": "eip155:968",
			"asset_address":    "0x75edC9335175Fc0552D51D48439F229c10420fe3",
			"receiver_address": "0x71d066Eb5C9402BB8bA8ED406D5D51edd320F862",
			"transfer_method":  "permit2", "payment_flow": "upfront",
		},
	}
	body, err := json.Marshal(document)
	if err != nil {
		t.Fatal(err)
	}
	client := httpClientFunc(func(request *http.Request) (*http.Response, error) {
		header := make(http.Header)
		header.Set("ETag", `"per-request-dyn"`)
		return &http.Response{StatusCode: http.StatusOK, Header: header, Body: io.NopCloser(strings.NewReader(string(body)))}, nil
	})
	fetcher, err := NewHTTPRuntimeConfigFetcher("https://agentpay.example.com", "svc_1", client)
	if err != nil {
		t.Fatal(err)
	}
	provider := DynamicProvider{
		Configs: NewCache(fetcher),
		Quotes:  NewMemoryQuoteClient(),
		Binder:  RequestBinder{},
		Price: func(context.Context, *http.Request, RequestBinding) (string, error) {
			return "250000", nil
		},
	}
	recorder := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "https://provider.example/research", strings.NewReader(`{"budget":"high"}`))
	req.Header.Set("Content-Type", "application/json")
	provider.Middleware(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Fatal("next must not run on unpaid challenge")
	})).ServeHTTP(recorder, req)
	if recorder.Code != http.StatusPaymentRequired {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	raw, err := base64.StdEncoding.DecodeString(recorder.Header().Get(PaymentRequiredHeader))
	if err != nil {
		t.Fatal(err)
	}
	var required types.PaymentRequired
	if err := json.Unmarshal(raw, &required); err != nil {
		t.Fatal(err)
	}
	if required.Accepts[0].Amount != "250000" {
		t.Fatalf("amount=%q", required.Accepts[0].Amount)
	}
	if required.Accepts[0].Extra[QuoteIDExtraKey] == nil || required.Accepts[0].Extra[Permit2NonceExtraKey] == nil {
		t.Fatalf("missing quote binding: %+v", required.Accepts[0].Extra)
	}
	if !strings.EqualFold(required.Accepts[0].Asset, "0x75edC9335175Fc0552D51D48439F229c10420fe3") ||
		!strings.EqualFold(required.Accepts[0].PayTo, "0x71d066Eb5C9402BB8bA8ED406D5D51edd320F862") {
		t.Fatalf("profile terms missing: %+v", required.Accepts[0])
	}
}

func TestDynamicProviderPassesParsedRetry(t *testing.T) {
	provider := DynamicProvider{
		Configs: runtimeConfigLoaderFunc(func(context.Context) (RuntimeConfig, error) {
			return RuntimeConfig{}, ErrRuntimeConfigInvalid
		}),
		Quotes: NewMemoryQuoteClient(),
		Price: func(context.Context, *http.Request, RequestBinding) (string, error) {
			t.Fatal("price must not run for signed retry")
			return "", nil
		},
	}
	payload := types.PaymentPayload{
		X402Version: 2,
		Accepted: types.PaymentRequirements{
			Scheme: "exact", Network: "eip155:968", Asset: "0x75edC9335175Fc0552D51D48439F229c10420fe3",
			Amount: "250000", PayTo: "0x71d066Eb5C9402BB8bA8ED406D5D51edd320F862",
			Extra: map[string]interface{}{"assetTransferMethod": "permit2", "paymentFlow": "upfront", QuoteIDExtraKey: "qt_1"},
		},
		Payload: map[string]interface{}{"signature": "not-verified"},
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	handler := provider.Middleware(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		retry, ok := PaymentRetryFromContext(request.Context())
		if !ok || retry.Payload.Accepted.Amount != "250000" {
			t.Fatalf("retry missing: %+v ok=%t", retry, ok)
		}
		writer.WriteHeader(http.StatusNoContent)
	}))
	request := httptest.NewRequest(http.MethodPost, "https://provider.example/research", nil)
	request.Header.Set(PaymentSignatureHeader, base64.StdEncoding.EncodeToString(raw))
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusNoContent {
		t.Fatalf("status=%d", recorder.Code)
	}
	if got := recorder.Result().Header.Get(QuoteExpiresAtHeader); got != "" {
		t.Fatalf("unexpected quote expiry on signed retry: %q", got)
	}
}
