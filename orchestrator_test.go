package agentpayprovider

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/x402-foundation/x402/go/v2/types"
)

type runtimeConfigLoaderFunc func(context.Context) (RuntimeConfig, error)

func (f runtimeConfigLoaderFunc) LoadRuntimeConfig(ctx context.Context) (RuntimeConfig, error) {
	return f(ctx)
}

type fakePaymentOrderClient struct {
	prepared       PreparedPaymentOrder
	settlement     SettlementResult
	confirmed      SettlementResult
	confirmedErr   error
	prepareInput   PreparePaymentOrderInput
	settleInput    SettlePaymentOrderInput
	prepareCalls   int
	settleCalls    int
	confirmedCalls int
}

func (f *fakePaymentOrderClient) Prepare(_ context.Context, input PreparePaymentOrderInput) (PreparedPaymentOrder, error) {
	f.prepareCalls++
	f.prepareInput = input
	return f.prepared, nil
}

func (f *fakePaymentOrderClient) Settle(_ context.Context, input SettlePaymentOrderInput) (SettlementResult, error) {
	f.settleCalls++
	f.settleInput = input
	return f.settlement, nil
}

func (f *fakePaymentOrderClient) LoadConfirmedSettlement(_ context.Context, paymentOrderID string) (SettlementResult, error) {
	f.confirmedCalls++
	if f.confirmedErr != nil {
		return SettlementResult{}, f.confirmedErr
	}
	if paymentOrderID != f.prepared.PaymentOrderID {
		return SettlementResult{}, ErrPaymentOrderClientInvalid
	}
	return f.confirmed, nil
}

func TestPaymentOrchestratorUsesFrozenConfigAndRestoresBusinessRequest(t *testing.T) {
	orders := &fakePaymentOrderClient{
		prepared:   PreparedPaymentOrder{PaymentOrderID: "ord_1", ServiceID: "svc_1", ConfigVersion: 7, PaymentStatus: "PREPARED", SettlementLeaseAcquired: true, SettlementLeaseToken: "lease_1"},
		settlement: SettlementResult{State: SettlementConfirmed, PaymentOrderID: "ord_1", PaymentStatus: "PAID", CollectionStatus: "CONFIRMED", PaymentResponse: "response"},
	}
	orchestrator := PaymentOrchestrator{
		Configs: runtimeConfigLoaderFunc(func(context.Context) (RuntimeConfig, error) { return orchestrationConfig(), nil }),
		Orders:  orders,
	}
	request := httptest.NewRequest(http.MethodPost, "https://provider.example/research?topic=bot", strings.NewReader(`{"depth":2}`))
	request.Header.Set("Content-Type", "application/json")
	result, err := orchestrator.Settle(context.Background(), request, testPaymentRetry())
	if err != nil || !result.Confirmed() || orders.prepareCalls != 1 || orders.settleCalls != 1 {
		t.Fatalf("result=%+v prepare=%d settle=%d err=%v", result, orders.prepareCalls, orders.settleCalls, err)
	}
	if orders.prepareInput.ServiceID != "svc_1" || orders.prepareInput.ConfigVersion != 7 || orders.prepareInput.Request.ResourceURL != "https://provider.example/research" ||
		!strings.HasPrefix(orders.prepareInput.IdempotencyKey, "prepare_") || !strings.HasPrefix(orders.prepareInput.PaymentIdentifier, "pay_") {
		t.Fatalf("prepare input=%+v", orders.prepareInput)
	}
	if !strings.HasPrefix(orders.settleInput.IdempotencyKey, "settle_") || orders.settleInput.SettlementLeaseToken != "lease_1" {
		t.Fatalf("settle input=%+v", orders.settleInput)
	}
	body, readErr := io.ReadAll(request.Body)
	if readErr != nil || string(body) != `{"depth":2}` {
		t.Fatalf("business request body was not restored: %q err=%v", body, readErr)
	}
}

func TestPaymentOrchestratorDoesNotSettleWithoutLease(t *testing.T) {
	orders := &fakePaymentOrderClient{prepared: PreparedPaymentOrder{PaymentOrderID: "ord_1", ServiceID: "svc_1", ConfigVersion: 7, PaymentStatus: "SETTLING"}}
	orchestrator := PaymentOrchestrator{
		Configs: runtimeConfigLoaderFunc(func(context.Context) (RuntimeConfig, error) { return orchestrationConfig(), nil }),
		Orders:  orders,
	}
	result, err := orchestrator.Settle(context.Background(), httptest.NewRequest(http.MethodGet, "https://provider.example/research", nil), testPaymentRetry())
	if err != nil || result.State != SettlementPending || orders.prepareCalls != 1 || orders.settleCalls != 0 {
		t.Fatalf("result=%+v prepare=%d settle=%d err=%v", result, orders.prepareCalls, orders.settleCalls, err)
	}
}

func TestPaymentOrchestratorUsesConfirmedOrderWithoutReopeningSettlement(t *testing.T) {
	orders := &fakePaymentOrderClient{
		prepared:  PreparedPaymentOrder{PaymentOrderID: "ord_1", ServiceID: "svc_1", ConfigVersion: 7, PaymentStatus: "PAID"},
		confirmed: SettlementResult{State: SettlementConfirmed, PaymentOrderID: "ord_1", PaymentStatus: "PAID", CollectionStatus: "CONFIRMED", TransactionHash: "0xtx", Payer: "0xpayer", PaymentResponse: "response"},
	}
	orchestrator := PaymentOrchestrator{
		Configs: runtimeConfigLoaderFunc(func(context.Context) (RuntimeConfig, error) { return orchestrationConfig(), nil }),
		Orders:  orders,
	}
	result, err := orchestrator.Settle(context.Background(), httptest.NewRequest(http.MethodGet, "https://provider.example/research", nil), testPaymentRetry())
	if err != nil || !result.Confirmed() || result.Settlement.PaymentResponse != "response" || orders.prepareCalls != 1 || orders.settleCalls != 0 || orders.confirmedCalls != 1 {
		t.Fatalf("result=%+v prepare=%d settle=%d confirmed=%d err=%v", result, orders.prepareCalls, orders.settleCalls, orders.confirmedCalls, err)
	}
}

func orchestrationConfig() RuntimeConfig {
	config := runtimeConfigFixture()
	config.ServiceID = "svc_1"
	config.ConfigVersion = 7
	config.PaymentRequired.Resource.URL = "https://provider.example/research"
	return config
}

func testPaymentRetry() PaymentRetry {
	return PaymentRetry{
		RawHeader: "encoded-payment-signature",
		Payload: types.PaymentPayload{
			X402Version: 2,
			Accepted:    runtimeConfigFixture().PaymentRequired.Accepts[0],
			Payload:     map[string]any{"signature": "test"},
		},
	}
}

func quotedPaymentRetry(quoteID, amount string) PaymentRetry {
	retry := testPaymentRetry()
	retry.Payload.Accepted.Amount = amount
	if retry.Payload.Accepted.Extra == nil {
		retry.Payload.Accepted.Extra = map[string]interface{}{}
	}
	retry.Payload.Accepted.Extra[QuoteIDExtraKey] = quoteID
	return retry
}

func TestPaymentOrchestratorSettleUsesFrozenQuoteVersion(t *testing.T) {
	quotes := NewMemoryQuoteClient()
	template := orchestrationConfig().PaymentRequired
	// 先用当前配置算摘要，再写入 stub 报价（模拟挑战时已冻结的条款）。
	previewReq := httptest.NewRequest(http.MethodPost, "https://provider.example/research", strings.NewReader(`{"depth":2}`))
	previewReq.Header.Set("Content-Type", "application/json")
	binding, err := (RequestBinder{}).Bind(previewReq, "svc_1", 7, "https://provider.example/research")
	if err != nil {
		t.Fatal(err)
	}
	quote, err := quotes.CreateQuote(context.Background(), CreateQuoteInput{
		ServiceID: "svc_1", ConfigVersion: 7, Method: http.MethodPost,
		ResourceURL: template.Resource.URL, RequestHash: binding.RequestHash,
		RequestHashVersion: requestHashVersionV1, AmountAtomic: "250000", PaymentTemplate: template,
	})
	if err != nil {
		t.Fatal(err)
	}

	orders := &fakePaymentOrderClient{
		prepared:   PreparedPaymentOrder{PaymentOrderID: "ord_dyn", ServiceID: "svc_1", ConfigVersion: 7, PaymentStatus: "PREPARED", SettlementLeaseAcquired: true, SettlementLeaseToken: "lease_dyn"},
		settlement: SettlementResult{State: SettlementConfirmed, PaymentOrderID: "ord_dyn", PaymentStatus: "PAID", CollectionStatus: "CONFIRMED", PaymentResponse: "response"},
	}
	// Runtime Config 已换版到 99，且金额变成固定价占位；Settle 不得使用它们。
	stale := orchestrationConfig()
	stale.ConfigVersion = 99
	stale.PaymentRequired.Accepts[0].Amount = "1"
	orchestrator := PaymentOrchestrator{
		Configs: runtimeConfigLoaderFunc(func(context.Context) (RuntimeConfig, error) { return stale, nil }),
		Orders:  orders,
		Quotes:  quotes,
	}
	request := httptest.NewRequest(http.MethodPost, "https://provider.example/research", strings.NewReader(`{"depth":2}`))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set(QuoteIDHeader, quote.QuoteID)
	retry := testPaymentRetry()
	retry.Payload.Accepted.Amount = "250000"
	if retry.Payload.Accepted.Extra == nil {
		retry.Payload.Accepted.Extra = map[string]interface{}{}
	}
	retry.Payload.Accepted.Extra[QuoteIDExtraKey] = quote.QuoteID

	result, err := orchestrator.Settle(context.Background(), request, retry)
	if err != nil || !result.Confirmed() || result.QuoteID != quote.QuoteID {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if orders.prepareInput.ConfigVersion != 7 || orders.prepareInput.QuoteID != quote.QuoteID || orders.prepareInput.Request.RequestHash != binding.RequestHash {
		t.Fatalf("prepare must use frozen quote version: %+v", orders.prepareInput)
	}
}

type frozenSettlementFunc func(context.Context, string, string) (FrozenSettlement, error)

func (f frozenSettlementFunc) LookupFrozenSettlement(ctx context.Context, quoteID, paymentIdentifier string) (FrozenSettlement, error) {
	return f(ctx, quoteID, paymentIdentifier)
}

func TestPaymentOrchestratorRejectsQuoteLostWithoutFrozenSettlement(t *testing.T) {
	quotes := NewMemoryQuoteClient()
	template := orchestrationConfig().PaymentRequired
	previewReq := httptest.NewRequest(http.MethodPost, "https://provider.example/research", strings.NewReader(`{"depth":2}`))
	previewReq.Header.Set("Content-Type", "application/json")
	binding, err := (RequestBinder{}).Bind(previewReq, "svc_1", 7, "https://provider.example/research")
	if err != nil {
		t.Fatal(err)
	}
	quote, err := quotes.CreateQuote(context.Background(), CreateQuoteInput{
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
	orchestrator := PaymentOrchestrator{
		Configs: runtimeConfigLoaderFunc(func(context.Context) (RuntimeConfig, error) {
			stale := orchestrationConfig()
			stale.ConfigVersion = 99
			return stale, nil
		}),
		Orders: orders,
		Quotes: quotes,
		// 未配置 FrozenSettlements：默认路径不得用当前 Runtime Config 带 v99 进 Prepare。
	}
	retry := quotedPaymentRetry(quote.QuoteID, "250000")

	firstReq := httptest.NewRequest(http.MethodPost, "https://provider.example/research", strings.NewReader(`{"depth":2}`))
	firstReq.Header.Set("Content-Type", "application/json")
	firstReq.Header.Set(QuoteIDHeader, quote.QuoteID)
	if _, err := orchestrator.Settle(context.Background(), firstReq, retry); err != nil || orders.prepareCalls != 1 {
		t.Fatalf("first settle prepare=%d err=%v", orders.prepareCalls, err)
	}

	quotes.Forget(quote.QuoteID)
	secondReq := httptest.NewRequest(http.MethodPost, "https://provider.example/research", strings.NewReader(`{"depth":2}`))
	secondReq.Header.Set("Content-Type", "application/json")
	secondReq.Header.Set(QuoteIDHeader, quote.QuoteID)
	_, err = orchestrator.Settle(context.Background(), secondReq, retry)
	if err != ErrFrozenSettlementNotFound || orders.prepareCalls != 1 {
		t.Fatalf("missing frozen snapshot must fail closed before prepare: err=%v prepare=%d", err, orders.prepareCalls)
	}
}

func TestPaymentOrchestratorRejectsFrozenSettlementNotFound(t *testing.T) {
	quotes := NewMemoryQuoteClient()
	template := orchestrationConfig().PaymentRequired
	previewReq := httptest.NewRequest(http.MethodPost, "https://provider.example/research", strings.NewReader(`{"depth":2}`))
	previewReq.Header.Set("Content-Type", "application/json")
	binding, err := (RequestBinder{}).Bind(previewReq, "svc_1", 7, "https://provider.example/research")
	if err != nil {
		t.Fatal(err)
	}
	quote, err := quotes.CreateQuote(context.Background(), CreateQuoteInput{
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
	orchestrator := PaymentOrchestrator{
		Configs: runtimeConfigLoaderFunc(func(context.Context) (RuntimeConfig, error) { return orchestrationConfig(), nil }),
		Orders:  orders,
		Quotes:  quotes,
		FrozenSettlements: frozenSettlementFunc(func(context.Context, string, string) (FrozenSettlement, error) {
			return FrozenSettlement{}, ErrFrozenSettlementNotFound
		}),
	}
	retry := quotedPaymentRetry(quote.QuoteID, "250000")
	firstReq := httptest.NewRequest(http.MethodPost, "https://provider.example/research", strings.NewReader(`{"depth":2}`))
	firstReq.Header.Set("Content-Type", "application/json")
	firstReq.Header.Set(QuoteIDHeader, quote.QuoteID)
	if _, err := orchestrator.Settle(context.Background(), firstReq, retry); err != nil {
		t.Fatal(err)
	}
	quotes.Forget(quote.QuoteID)
	secondReq := httptest.NewRequest(http.MethodPost, "https://provider.example/research", strings.NewReader(`{"depth":2}`))
	secondReq.Header.Set("Content-Type", "application/json")
	secondReq.Header.Set(QuoteIDHeader, quote.QuoteID)
	_, err = orchestrator.Settle(context.Background(), secondReq, retry)
	if err != ErrFrozenSettlementNotFound || orders.prepareCalls != 1 {
		t.Fatalf("ErrFrozenSettlementNotFound must not fall back to runtime config: err=%v prepare=%d", err, orders.prepareCalls)
	}
}

func TestPaymentOrchestratorRecoversWithFrozenSettlementAfterQuoteLostAndVersionBump(t *testing.T) {
	quotes := NewMemoryQuoteClient()
	template := orchestrationConfig().PaymentRequired
	previewReq := httptest.NewRequest(http.MethodPost, "https://provider.example/research", strings.NewReader(`{"depth":2}`))
	previewReq.Header.Set("Content-Type", "application/json")
	binding, err := (RequestBinder{}).Bind(previewReq, "svc_1", 7, "https://provider.example/research")
	if err != nil {
		t.Fatal(err)
	}
	quote, err := quotes.CreateQuote(context.Background(), CreateQuoteInput{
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
	frozenCalls := 0
	orchestrator := PaymentOrchestrator{
		Configs: runtimeConfigLoaderFunc(func(context.Context) (RuntimeConfig, error) {
			stale := orchestrationConfig()
			stale.ConfigVersion = 99
			stale.PaymentRequired.Accepts[0].Amount = "1"
			return stale, nil
		}),
		Orders: orders,
		Quotes: quotes,
		FrozenSettlements: frozenSettlementFunc(func(_ context.Context, quoteID, paymentIdentifier string) (FrozenSettlement, error) {
			frozenCalls++
			if quoteID != quote.QuoteID || paymentIdentifier != paymentID {
				t.Fatalf("frozen lookup ids quote=%s pay=%s", quoteID, paymentIdentifier)
			}
			return FrozenSettlement{
				ServiceID: "svc_1", ConfigVersion: 7, ResourceURL: "https://provider.example/research",
				RequestHash: binding.RequestHash,
			}, nil
		}),
	}

	firstReq := httptest.NewRequest(http.MethodPost, "https://provider.example/research", strings.NewReader(`{"depth":2}`))
	firstReq.Header.Set("Content-Type", "application/json")
	firstReq.Header.Set(QuoteIDHeader, quote.QuoteID)
	if _, err := orchestrator.Settle(context.Background(), firstReq, retry); err != nil || orders.prepareCalls != 1 {
		t.Fatalf("first settle prepare=%d err=%v", orders.prepareCalls, err)
	}
	if orders.prepareInput.ConfigVersion != 7 || orders.prepareInput.Request.RequestHash != binding.RequestHash {
		t.Fatalf("first prepare must use quote v7: %+v", orders.prepareInput)
	}

	quotes.Forget(quote.QuoteID)
	secondReq := httptest.NewRequest(http.MethodPost, "https://provider.example/research", strings.NewReader(`{"depth":2}`))
	secondReq.Header.Set("Content-Type", "application/json")
	secondReq.Header.Set(QuoteIDHeader, quote.QuoteID)
	second, err := orchestrator.Settle(context.Background(), secondReq, retry)
	if err != nil || second.State != SettlementPending || orders.prepareCalls != 2 || frozenCalls != 1 {
		t.Fatalf("retry result=%+v prepare=%d frozen=%d err=%v", second, orders.prepareCalls, frozenCalls, err)
	}
	if orders.prepareInput.ConfigVersion != 7 || orders.prepareInput.Request.ResourceURL != "https://provider.example/research" ||
		orders.prepareInput.Request.RequestHash != binding.RequestHash || orders.prepareInput.QuoteID != quote.QuoteID {
		t.Fatalf("recovery after version bump must reuse frozen v7 binding: %+v", orders.prepareInput)
	}
}

func TestPaymentOrchestratorRecoversViaQuoteFrozenSettlementSource(t *testing.T) {
	local := NewMemoryQuoteClient()
	remote := NewMemoryQuoteClient()
	template := orchestrationConfig().PaymentRequired
	previewReq := httptest.NewRequest(http.MethodPost, "https://provider.example/research", strings.NewReader(`{"depth":2}`))
	previewReq.Header.Set("Content-Type", "application/json")
	binding, err := (RequestBinder{}).Bind(previewReq, "svc_1", 7, "https://provider.example/research")
	if err != nil {
		t.Fatal(err)
	}
	input := CreateQuoteInput{
		ServiceID: "svc_1", ConfigVersion: 7, Method: http.MethodPost,
		ResourceURL: template.Resource.URL, RequestHash: binding.RequestHash,
		RequestHashVersion: requestHashVersionV1, AmountAtomic: "250000", PaymentTemplate: template,
	}
	quote, err := local.CreateQuote(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	// 模拟跨进程：本地缓存丢失，远程 AgentPay（HTTP GetQuote）仍保留同 ID 冻结报价。
	remote.mu.Lock()
	remote.quotes[quote.QuoteID] = cloneAuthoritativeQuote(quote)
	remote.mu.Unlock()

	orders := &fakePaymentOrderClient{
		prepared: PreparedPaymentOrder{PaymentOrderID: "ord_pending", ServiceID: "svc_1", ConfigVersion: 7, PaymentStatus: "SETTLING"},
	}
	orchestrator := PaymentOrchestrator{
		Configs: runtimeConfigLoaderFunc(func(context.Context) (RuntimeConfig, error) {
			stale := orchestrationConfig()
			stale.ConfigVersion = 99
			return stale, nil
		}),
		Orders:            orders,
		Quotes:            local,
		FrozenSettlements: QuoteFrozenSettlementSource{Quotes: remote},
	}
	retry := quotedPaymentRetry(quote.QuoteID, "250000")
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
	if err != nil || second.State != SettlementPending || orders.prepareCalls != 2 {
		t.Fatalf("result=%+v prepare=%d err=%v", second, orders.prepareCalls, err)
	}
	if orders.prepareInput.ConfigVersion != 7 || orders.prepareInput.Request.RequestHash != binding.RequestHash {
		t.Fatalf("QuoteFrozenSettlementSource must restore frozen v7: %+v", orders.prepareInput)
	}
}

func TestPaymentOrchestratorRejectsPartialQuoteReference(t *testing.T) {
	orders := &fakePaymentOrderClient{}
	orchestrator := PaymentOrchestrator{
		Configs: runtimeConfigLoaderFunc(func(context.Context) (RuntimeConfig, error) { return orchestrationConfig(), nil }),
		Orders:  orders,
		Quotes:  NewMemoryQuoteClient(),
	}
	request := httptest.NewRequest(http.MethodPost, "https://provider.example/research", strings.NewReader(`{}`))
	request.Header.Set(QuoteIDHeader, "qt_only_header")
	retry := testPaymentRetry()
	_, err := orchestrator.Settle(context.Background(), request, retry)
	if err != ErrQuoteBindingMismatch || orders.prepareCalls != 0 {
		t.Fatalf("header-only quote ref must be rejected: err=%v prepare=%d", err, orders.prepareCalls)
	}

	request2 := httptest.NewRequest(http.MethodPost, "https://provider.example/research", strings.NewReader(`{}`))
	retry2 := testPaymentRetry()
	retry2.Payload.Accepted.Extra = map[string]interface{}{QuoteIDExtraKey: "qt_only_payload"}
	_, err = orchestrator.Settle(context.Background(), request2, retry2)
	if err != ErrQuoteBindingMismatch || orders.prepareCalls != 0 {
		t.Fatalf("payload-only quote ref must be rejected: err=%v prepare=%d", err, orders.prepareCalls)
	}
}

func TestPaymentOrchestratorRejectsTamperedBodyAgainstQuote(t *testing.T) {
	quotes := NewMemoryQuoteClient()
	template := orchestrationConfig().PaymentRequired
	previewReq := httptest.NewRequest(http.MethodPost, "https://provider.example/research", strings.NewReader(`{"depth":2}`))
	previewReq.Header.Set("Content-Type", "application/json")
	binding, err := (RequestBinder{}).Bind(previewReq, "svc_1", 7, "https://provider.example/research")
	if err != nil {
		t.Fatal(err)
	}
	quote, err := quotes.CreateQuote(context.Background(), CreateQuoteInput{
		ServiceID: "svc_1", ConfigVersion: 7, Method: http.MethodPost,
		ResourceURL: template.Resource.URL, RequestHash: binding.RequestHash,
		RequestHashVersion: requestHashVersionV1, AmountAtomic: "250000", PaymentTemplate: template,
	})
	if err != nil {
		t.Fatal(err)
	}
	orders := &fakePaymentOrderClient{}
	orchestrator := PaymentOrchestrator{
		Configs: runtimeConfigLoaderFunc(func(context.Context) (RuntimeConfig, error) { return orchestrationConfig(), nil }),
		Orders:  orders,
		Quotes:  quotes,
	}
	request := httptest.NewRequest(http.MethodPost, "https://provider.example/research", strings.NewReader(`{"depth":999}`))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set(QuoteIDHeader, quote.QuoteID)
	retry := testPaymentRetry()
	retry.Payload.Accepted.Extra = map[string]interface{}{QuoteIDExtraKey: quote.QuoteID}
	_, err = orchestrator.Settle(context.Background(), request, retry)
	if err != ErrQuoteBindingMismatch || orders.prepareCalls != 0 {
		t.Fatalf("tampered body must fail before prepare: err=%v prepare=%d", err, orders.prepareCalls)
	}
}
