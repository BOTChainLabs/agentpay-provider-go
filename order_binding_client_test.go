package agentpayprovider

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestHTTPOrderBindingClientLookupByQuote(t *testing.T) {
	hash := strings.Repeat("a", 64)
	client := httpClientFunc(func(request *http.Request) (*http.Response, error) {
		if request.Method != http.MethodGet || request.URL.Path != "/agentpay/v1/payment-orders:lookup" ||
			request.URL.Query().Get("quote_id") != "quote_1" || request.Header.Get("X-API-Key") != "ak_test" {
			t.Fatalf("unexpected request: %s %s headers=%v", request.Method, request.URL.String(), request.Header)
		}
		return orderHTTPResponse(http.StatusOK, nil, `{
			"data":{
				"payment_order_id":"ord_1","quote_id":"quote_1","service_id":"svc_1","config_version":7,
				"payment_identifier":"pay_1",
				"request":{"method":"POST","resource_url":"https://provider.example/research","request_hash":"`+hash+`","request_hash_version":"agentpay-request-v1"}
			}
		}`), nil
	})
	orders, err := NewHTTPOrderBindingClient("https://agentpay.example/agentpay", "ak_test", client)
	if err != nil {
		t.Fatal(err)
	}
	binding, err := orders.LookupFrozenOrderByQuote(context.Background(), "quote_1")
	if err != nil || binding.ServiceID != "svc_1" || binding.ConfigVersion != 7 || binding.Request.RequestHash != hash {
		t.Fatalf("binding=%+v err=%v", binding, err)
	}
}

func TestHTTPOrderBindingClientMapsOrderNotFound(t *testing.T) {
	client := httpClientFunc(func(*http.Request) (*http.Response, error) {
		return orderHTTPResponse(http.StatusNotFound, nil, `{"error":{"code":"ORDER_NOT_FOUND","retryable":false}}`), nil
	})
	orders, err := NewHTTPOrderBindingClient("https://agentpay.example", "ak_test", client)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := orders.LookupFrozenOrderByQuote(context.Background(), "quote_missing"); err != ErrFrozenSettlementNotFound {
		t.Fatalf("err=%v", err)
	}
}

type frozenOrderBindingFunc func(context.Context, string) (FrozenOrderBinding, error)

func (f frozenOrderBindingFunc) LookupFrozenOrderByQuote(ctx context.Context, quoteID string) (FrozenOrderBinding, error) {
	return f(ctx, quoteID)
}

func TestPaymentOrchestratorRecoversViaOrderFrozenSettlementSource(t *testing.T) {
	local := NewMemoryQuoteClient()
	template := orchestrationConfig().PaymentRequired
	previewReq := httptest.NewRequest(http.MethodPost, "https://provider.example/research", strings.NewReader(`{"depth":2}`))
	previewReq.Header.Set("Content-Type", "application/json")
	binding, err := (RequestBinder{}).Bind(previewReq, "svc_1", 7, "https://provider.example/research")
	if err != nil {
		t.Fatal(err)
	}
	quote, err := local.CreateQuote(context.Background(), CreateQuoteInput{
		ServiceID: "svc_1", ConfigVersion: 7, Method: http.MethodPost,
		ResourceURL: template.Resource.URL, RequestHash: binding.RequestHash,
		RequestHashVersion: requestHashVersionV1, AmountAtomic: "250000", PaymentTemplate: template,
	})
	if err != nil {
		t.Fatal(err)
	}
	orders := &fakePaymentOrderClient{
		prepared: PreparedPaymentOrder{PaymentOrderID: "ord_pending", ServiceID: "svc_1", ConfigVersion: 7, PaymentStatus: "SETTLING"},
	}
	retry := quotedPaymentRetry(quote.QuoteID, "250000")
	paymentID, err := DefaultPaymentIdentifier(retry)
	if err != nil {
		t.Fatal(err)
	}
	lookupCalls := 0
	orchestrator := PaymentOrchestrator{
		Configs: runtimeConfigLoaderFunc(func(context.Context) (RuntimeConfig, error) {
			stale := orchestrationConfig()
			stale.ConfigVersion = 99
			return stale, nil
		}),
		Orders: orders,
		Quotes: local,
		FrozenSettlements: OrderFrozenSettlementSource{
			Orders: frozenOrderBindingFunc(func(_ context.Context, quoteID string) (FrozenOrderBinding, error) {
				lookupCalls++
				if quoteID != quote.QuoteID {
					t.Fatalf("quoteID=%s", quoteID)
				}
				return FrozenOrderBinding{
					PaymentOrderID: "ord_pending", QuoteID: quote.QuoteID, ServiceID: "svc_1", ConfigVersion: 7,
					PaymentIdentifier: paymentID,
					Request: RequestBinding{
						Method: http.MethodPost, ResourceURL: "https://provider.example/research",
						RequestHash: binding.RequestHash, RequestHashVersion: requestHashVersionV1,
					},
				}, nil
			}),
		},
	}

	firstReq := httptest.NewRequest(http.MethodPost, "https://provider.example/research", strings.NewReader(`{"depth":2}`))
	firstReq.Header.Set("Content-Type", "application/json")
	firstReq.Header.Set(QuoteIDHeader, quote.QuoteID)
	if _, err := orchestrator.Settle(context.Background(), firstReq, retry); err != nil {
		t.Fatal(err)
	}

	local.Forget(quote.QuoteID)
	secondReq := httptest.NewRequest(http.MethodPost, "https://provider.example/research", strings.NewReader(`{"depth":2}`))
	secondReq.Header.Set("Content-Type", "application/json")
	secondReq.Header.Set(QuoteIDHeader, quote.QuoteID)
	second, err := orchestrator.Settle(context.Background(), secondReq, retry)
	if err != nil || second.State != SettlementPending || orders.prepareCalls != 2 || lookupCalls != 1 {
		t.Fatalf("result=%+v prepare=%d lookup=%d err=%v", second, orders.prepareCalls, lookupCalls, err)
	}
	if orders.prepareInput.ConfigVersion != 7 || orders.prepareInput.Request.RequestHash != binding.RequestHash {
		t.Fatalf("order frozen source must restore v7: %+v", orders.prepareInput)
	}
}
