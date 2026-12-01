package agentpayprovider

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestHTTPQuoteClientCreateAndGetQuote(t *testing.T) {
	template := orchestrationConfig().PaymentRequired
	requestHash := strings.Repeat("a", 64)
	quoteID := "quote_11111111-1111-1111-1111-111111111111"
	required, err := buildQuotedPaymentRequired(CreateQuoteInput{
		ServiceID: "svc_1", ConfigVersion: 7, Method: http.MethodPost,
		ResourceURL: template.Resource.URL, RequestHash: requestHash,
		RequestHashVersion: requestHashVersionV1, AmountAtomic: "250000", PaymentTemplate: template,
	}, quoteID)
	if err != nil {
		t.Fatal(err)
	}
	expiresAt := time.Date(2026, 12, 1, 12, 5, 0, 0, time.UTC)
	createBody, err := json.Marshal(map[string]any{
		"data": map[string]any{
			"quote_id": quoteID, "service_id": "svc_1", "config_version": 7, "amount": "250000",
			"binding_version": quoteBindingVersionV0, "expires_at": expiresAt.Format(time.RFC3339),
			"request": map[string]any{
				"method": "POST", "resource_url": template.Resource.URL,
				"request_hash": requestHash, "request_hash_version": requestHashVersionV1,
			},
			"payment_required": required,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	var createdBody []byte
	client := httpClientFunc(func(request *http.Request) (*http.Response, error) {
		if request.Header.Get("X-API-Key") != "ak_test" {
			t.Fatalf("missing api key: %v", request.Header)
		}
		switch {
		case request.Method == http.MethodPost && request.URL.Path == "/agentpay/v1/payment-quotes":
			var body struct {
				ServiceID     string `json:"service_id"`
				ConfigVersion int    `json:"config_version"`
				Amount        string `json:"amount"`
				Request       struct {
					Method             string `json:"method"`
					ResourceURL        string `json:"resource_url"`
					RequestHash        string `json:"request_hash"`
					RequestHashVersion string `json:"request_hash_version"`
				} `json:"request"`
			}
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			createdBody, _ = json.Marshal(body)
			if body.ServiceID != "svc_1" || body.ConfigVersion != 7 || body.Amount != "250000" ||
				body.Request.RequestHash != requestHash || body.Request.RequestHashVersion != requestHashVersionV1 ||
				strings.Contains(string(createdBody), "payment_required") || strings.Contains(string(createdBody), "pay_to") {
				t.Fatalf("create body must only send quote request fields: %s", createdBody)
			}
			return orderHTTPResponse(http.StatusCreated, nil, string(createBody)), nil
		case request.Method == http.MethodGet && request.URL.Path == "/agentpay/v1/payment-quotes/"+quoteID:
			return orderHTTPResponse(http.StatusOK, nil, string(createBody)), nil
		default:
			t.Fatalf("unexpected %s %s", request.Method, request.URL.Path)
			return nil, nil
		}
	})
	quotes, err := NewHTTPQuoteClient("https://agentpay.example/agentpay", "ak_test", client)
	if err != nil {
		t.Fatal(err)
	}
	quote, err := quotes.CreateQuote(context.Background(), CreateQuoteInput{
		ServiceID: "svc_1", ConfigVersion: 7, Method: http.MethodPost,
		ResourceURL: template.Resource.URL, RequestHash: requestHash,
		RequestHashVersion: requestHashVersionV1, AmountAtomic: "250000", PaymentTemplate: template,
	})
	if err != nil || quote.QuoteID != quoteID || quote.ConfigVersion != 7 || quote.AmountAtomic != "250000" {
		t.Fatalf("quote=%+v err=%v", quote, err)
	}
	nonce, _ := quote.PaymentRequired.Accepts[0].Extra[Permit2NonceExtraKey].(string)
	expected, err := deriveQuotePermit2Nonce(quoteID, requestHash, "250000",
		quote.PaymentRequired.Accepts[0].PayTo, quote.PaymentRequired.Accepts[0].Asset, string(quote.PaymentRequired.Accepts[0].Network))
	if err != nil || nonce != expected {
		t.Fatalf("nonce=%q expected=%q err=%v", nonce, expected, err)
	}
	loaded, err := quotes.GetQuote(context.Background(), quoteID)
	if err != nil || loaded.RequestHash != requestHash || !loaded.ExpiresAt.Equal(expiresAt) {
		t.Fatalf("loaded=%+v err=%v", loaded, err)
	}
}

func TestHTTPQuoteClientMapsNotFoundAndRateLimit(t *testing.T) {
	client := httpClientFunc(func(request *http.Request) (*http.Response, error) {
		switch {
		case strings.HasSuffix(request.URL.Path, "/missing"):
			return orderHTTPResponse(http.StatusNotFound, nil, `{"error":{"code":"QUOTE_NOT_FOUND","retryable":false}}`), nil
		default:
			return orderHTTPResponse(http.StatusTooManyRequests, nil, `{"error":{"code":"RATE_LIMITED","retryable":true}}`), nil
		}
	})
	quotes, err := NewHTTPQuoteClient("https://agentpay.example", "ak_test", client)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := quotes.GetQuote(context.Background(), "missing"); err != ErrQuoteNotFound {
		t.Fatalf("err=%v", err)
	}
	_, err = quotes.CreateQuote(context.Background(), CreateQuoteInput{
		ServiceID: "svc_1", ConfigVersion: 1, Method: http.MethodPost,
		ResourceURL: "https://provider.example/research", RequestHash: strings.Repeat("b", 64),
		RequestHashVersion: requestHashVersionV1, AmountAtomic: "1000",
	})
	sdkErr, ok := err.(*SDKError)
	if !ok || sdkErr.Code != CodeAgentPayUnavailable || !sdkErr.Retryable {
		t.Fatalf("rate limit must be retryable unavailable: err=%v", err)
	}
}

func TestHTTPPaymentOrderClientMapsQuoteAlreadyConsumed(t *testing.T) {
	client := httpClientFunc(func(*http.Request) (*http.Response, error) {
		return orderHTTPResponse(http.StatusConflict, nil, `{"error":{"code":"QUOTE_ALREADY_CONSUMED","retryable":false}}`), nil
	})
	orders, err := NewHTTPPaymentOrderClient("https://agentpay.example", "ak_test", client)
	if err != nil {
		t.Fatal(err)
	}
	_, err = orders.Prepare(context.Background(), PreparePaymentOrderInput{
		ServiceID: "svc_1", ConfigVersion: 2, QuoteID: "quote_1", PaymentIdentifier: "pay_1",
		PaymentSignature: "signature", IdempotencyKey: "prepare_1",
		Request: RequestBinding{Method: http.MethodPost, ResourceURL: "https://provider.example/research", RequestHash: strings.Repeat("a", 64), RequestHashVersion: requestHashVersionV1},
	})
	sdkErr, ok := err.(*SDKError)
	if !ok || sdkErr.Code != CodeQuoteAlreadyConsumed || sdkErr.Retryable {
		t.Fatalf("err=%v", err)
	}
}
