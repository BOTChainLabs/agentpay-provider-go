package agentpayprovider

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestHTTPPaymentOrderClientPrepareAndSettle(t *testing.T) {
	settlementHeaders := make(http.Header)
	settlementHeaders.Set("PAYMENT-RESPONSE", "payment-response-base64")
	client := httpClientFunc(func(request *http.Request) (*http.Response, error) {
		if request.Header.Get("X-API-Key") != "ak_test" || request.Header.Get("Idempotency-Key") == "" {
			t.Fatalf("missing credential or idempotency key: %v", request.Header)
		}
		switch request.URL.Path {
		case "/agentpay/v1/payment-orders:prepare":
			var body struct {
				ServiceID     string `json:"service_id"`
				ConfigVersion int    `json:"config_version"`
				Request       struct {
					RequestHashVersion string `json:"request_hash_version"`
				} `json:"request"`
			}
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil || body.ServiceID != "svc_1" || body.ConfigVersion != 2 || body.Request.RequestHashVersion != requestHashVersionV1 {
				t.Fatalf("invalid prepare: %+v err=%v", body, err)
			}
			return orderHTTPResponse(http.StatusOK, nil, `{"data":{"payment_order_id":"ord_1","service_id":"svc_1","config_version":2,"payment_status":"PREPARED","expires_at":"2026-10-12T00:00:00Z","settlement_lease_acquired":true,"settlement_lease_token":"lease_1"}}`), nil
		case "/agentpay/v1/payment-orders/ord_1:settle":
			return orderHTTPResponse(http.StatusOK, settlementHeaders, `{"data":{"payment_order_id":"ord_1","payment_status":"PAID","collection_status":"CONFIRMED","tx_hash":"0xtx","payer":"0xpayer","retry_after_seconds":0}}`), nil
		default:
			t.Fatalf("unexpected path: %s", request.URL.Path)
			return nil, nil
		}
	})
	orders, err := NewHTTPPaymentOrderClient("https://agentpay.example/agentpay", "ak_test", client)
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := orders.Prepare(context.Background(), PreparePaymentOrderInput{
		ServiceID: "svc_1", ConfigVersion: 2, PaymentIdentifier: "pay_1", PaymentSignature: "signature", IdempotencyKey: "prepare_1",
		Request: RequestBinding{Method: http.MethodPost, ResourceURL: "https://provider.example/research", RequestHash: strings.Repeat("a", 64), RequestHashVersion: requestHashVersionV1},
	})
	if err != nil || prepared.PaymentOrderID != "ord_1" || !prepared.SettlementLeaseAcquired || prepared.SettlementLeaseToken != "lease_1" || !prepared.ExpiresAt.Equal(time.Date(2026, 10, 12, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("prepared=%+v err=%v", prepared, err)
	}
	settled, err := orders.Settle(context.Background(), SettlePaymentOrderInput{PaymentOrderID: prepared.PaymentOrderID, SettlementLeaseToken: prepared.SettlementLeaseToken, IdempotencyKey: "settle_1"})
	if err != nil || settled.State != SettlementConfirmed || settled.PaymentResponse != "payment-response-base64" || settled.TransactionHash != "0xtx" {
		t.Fatalf("settled=%+v err=%v", settled, err)
	}
}

func TestHTTPPaymentOrderClientTreatsUnknownAsPending(t *testing.T) {
	transport := httpClientFunc(func(*http.Request) (*http.Response, error) {
		return orderHTTPResponse(http.StatusAccepted, nil, `{"data":{"payment_order_id":"ord_1","payment_status":"SETTLING","collection_status":"UNKNOWN","tx_hash":"0xtx","retry_after_seconds":12}}`), nil
	})
	client, err := NewHTTPPaymentOrderClient("https://agentpay.example", "ak_test", transport)
	if err != nil {
		t.Fatal(err)
	}
	settled, err := client.Settle(context.Background(), SettlePaymentOrderInput{PaymentOrderID: "ord_1", SettlementLeaseToken: "lease_1", IdempotencyKey: "settle_1"})
	if err != nil || settled.State != SettlementPending || settled.RetryAfterSeconds != 12 || settled.PaymentResponse != "" {
		t.Fatalf("settled=%+v err=%v", settled, err)
	}
}

func TestHTTPPaymentOrderClientLoadsConfirmedSettlementWithoutCallingSettle(t *testing.T) {
	settlementHeaders := make(http.Header)
	settlementHeaders.Set("PAYMENT-RESPONSE", "payment-response-base64")
	client := httpClientFunc(func(request *http.Request) (*http.Response, error) {
		if request.Method != http.MethodGet || request.URL.Path != "/v1/payment-orders/ord_1" || request.Header.Get("X-API-Key") != "ak_test" {
			t.Fatalf("unexpected confirmed settlement request: %s %s headers=%v", request.Method, request.URL.Path, request.Header)
		}
		return orderHTTPResponse(http.StatusOK, settlementHeaders, `{"data":{"payment_order_id":"ord_1","payment_status":"PAID","collection_status":"CONFIRMED","tx_hash":"0xtx","payer_address":"0xpayer"}}`), nil
	})
	orders, err := NewHTTPPaymentOrderClient("https://agentpay.example", "ak_test", client)
	if err != nil {
		t.Fatal(err)
	}
	settled, err := orders.LoadConfirmedSettlement(context.Background(), "ord_1")
	if err != nil || settled.State != SettlementConfirmed || settled.PaymentResponse != "payment-response-base64" || settled.TransactionHash != "0xtx" || settled.Payer != "0xpayer" {
		t.Fatalf("settled=%+v err=%v", settled, err)
	}
}

func TestHTTPPaymentOrderClientFulfillmentLifecycle(t *testing.T) {
	requestHash := strings.Repeat("a", 64)
	resultHash := fulfillmentBodyHash([]byte(`{"ok":true}`))
	client := httpClientFunc(func(request *http.Request) (*http.Response, error) {
		if request.Method != http.MethodPost || request.Header.Get("X-API-Key") != "ak_test" || request.Header.Get("Idempotency-Key") == "" {
			t.Fatalf("invalid fulfillment request: %s %v", request.Method, request.Header)
		}
		switch request.URL.Path {
		case "/v1/payment-orders/ord_1:start-fulfillment":
			return orderHTTPResponse(http.StatusOK, nil, `{"data":{"payment_order_id":"ord_1","payment_identifier":"pay_1","invocation_id":"ord_1","fulfillment_status":"RUNNING","attempt_count":1,"request_hash":"`+requestHash+`","fulfillment_lease":{"token":"lease_1","expires_at":"2026-10-13T00:01:00Z"}}}`), nil
		case "/v1/payment-orders/ord_1:store-result":
			var body struct {
				ResultCacheKey string `json:"result_cache_key"`
				BodyBase64     string `json:"body_base64"`
			}
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil || body.ResultCacheKey != "agentpay-result://proj_1/ord_1/response" || body.BodyBase64 == "" {
				t.Fatalf("invalid store request: %+v err=%v", body, err)
			}
			return orderHTTPResponse(http.StatusOK, nil, `{"data":{"payment_order_id":"ord_1","result_cache_key":"agentpay-result://proj_1/ord_1/response","result_hash":"`+resultHash+`","byte_size":11}}`), nil
		case "/v1/payment-orders/ord_1:complete-fulfillment":
			return orderHTTPResponse(http.StatusOK, nil, `{"data":{"payment_order_id":"ord_1","fulfillment_status":"SUCCEEDED","result_hash":"`+resultHash+`","result_cache_key":"agentpay-result://proj_1/ord_1/response","finished_at":"2026-10-13T00:00:00Z"}}`), nil
		case "/v1/payment-orders/ord_1:fail-fulfillment":
			return orderHTTPResponse(http.StatusOK, nil, `{"data":{"payment_order_id":"ord_1","fulfillment_status":"RETRYABLE","next_retry_at":"2026-10-13T00:02:00Z","attempt_count":1}}`), nil
		default:
			t.Fatalf("unexpected path: %s", request.URL.Path)
			return nil, nil
		}
	})
	orders, err := NewHTTPPaymentOrderClient("https://agentpay.example", "ak_test", client)
	if err != nil {
		t.Fatal(err)
	}
	started, err := orders.StartFulfillment(context.Background(), StartFulfillmentInput{PaymentOrderID: "ord_1", RequestHash: requestHash, IdempotencyKey: "start_1"})
	if err != nil || started.LeaseToken != "lease_1" || started.Reused {
		t.Fatalf("started=%+v err=%v", started, err)
	}
	stored, err := orders.StoreFulfillmentResult(context.Background(), StoreFulfillmentResultInput{PaymentOrderID: "ord_1", ResultCacheKey: "agentpay-result://proj_1/ord_1/response", Body: []byte(`{"ok":true}`), IdempotencyKey: "store_1"})
	if err != nil || stored.ResultHash != resultHash || stored.ByteSize != 11 {
		t.Fatalf("stored=%+v err=%v", stored, err)
	}
	completed, err := orders.CompleteFulfillment(context.Background(), CompleteFulfillmentInput{PaymentOrderID: "ord_1", LeaseToken: started.LeaseToken, ResultHash: resultHash, ResultCacheKey: stored.ResultCacheKey, IdempotencyKey: "complete_1"})
	if err != nil || completed.Status != "SUCCEEDED" || completed.FinishedAt.IsZero() {
		t.Fatalf("completed=%+v err=%v", completed, err)
	}
	failed, err := orders.FailFulfillment(context.Background(), FailFulfillmentInput{PaymentOrderID: "ord_1", LeaseToken: "lease_2", FailureCode: "HANDLER_FAILED", FailureReason: "provider handler execution failed", Retryable: true, IdempotencyKey: "fail_1"})
	if err != nil || failed.Status != "RETRYABLE" || failed.NextRetryAt == nil {
		t.Fatalf("failed=%+v err=%v", failed, err)
	}
}

var _ ReceiptReader = (*HTTPPaymentOrderClient)(nil)

func TestHTTPPaymentOrderClientLoadReceiptSuccess(t *testing.T) {
	client := httpClientFunc(func(request *http.Request) (*http.Response, error) {
		if request.Method != http.MethodGet || request.URL.Path != "/agentpay/v1/payment-orders/ord_1/receipt" {
			t.Fatalf("unexpected receipt request: %s %s", request.Method, request.URL.Path)
		}
		if request.Header.Get("X-API-Key") != "ak_read" || request.Header.Get("Accept") != "application/json" {
			t.Fatalf("unexpected headers: %v", request.Header)
		}
		if request.Header.Get("X-Order-Access-Token") != "" {
			t.Fatalf("provider receipt request must not send payer token: %v", request.Header)
		}
		return orderHTTPResponse(http.StatusOK, nil, `{"data":{
			"receipt_version":"1",
			"payment_order_id":"ord_1",
			"payment_identifier":"pay_1",
			"payer_address":"0x1111111111111111111111111111111111111111",
			"receiver_address":"0x2222222222222222222222222222222222222222",
			"amount":"1500000",
			"asset":"0x3333333333333333333333333333333333333333",
			"network":"eip155:968",
			"scheme":"exact",
			"transfer_method":"permit2",
			"transaction":"0xabc123",
			"confirmed_block_number":42001,
			"paid_at":"2026-12-01T10:20:30Z"
		}}`), nil
	})
	orders, err := NewHTTPPaymentOrderClient("https://agentpay.example/agentpay", "ak_read", client)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := orders.LoadReceipt(context.Background(), "ord_1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	wantPaidAt := time.Date(2026, 12, 1, 10, 20, 30, 0, time.UTC)
	if receipt.ReceiptVersion != "1" ||
		receipt.PaymentOrderID != "ord_1" ||
		receipt.PaymentIdentifier != "pay_1" ||
		receipt.PayerAddress != "0x1111111111111111111111111111111111111111" ||
		receipt.ReceiverAddress != "0x2222222222222222222222222222222222222222" ||
		receipt.Amount != "1500000" ||
		receipt.Asset != "0x3333333333333333333333333333333333333333" ||
		receipt.Network != "eip155:968" ||
		receipt.Scheme != "exact" ||
		receipt.TransferMethod != "permit2" ||
		receipt.Transaction != "0xabc123" ||
		receipt.ConfirmedBlockNumber != 42001 ||
		!receipt.PaidAt.Equal(wantPaidAt) {
		t.Fatalf("unexpected receipt: %+v", receipt)
	}
}

func TestHTTPPaymentOrderClientLoadReceiptErrors(t *testing.T) {
	cases := []struct {
		name          string
		status        int
		body          string
		wantCode      Code
		wantRetryable bool
	}{
		{
			name:          "not confirmed",
			status:        http.StatusConflict,
			body:          `{"error":{"code":"PAYMENT_NOT_CONFIRMED","message":"支付尚未确认","retryable":false}}`,
			wantCode:      CodePaymentNotConfirmed,
			wantRetryable: false,
		},
		{
			name:          "integrity disputed",
			status:        http.StatusConflict,
			body:          `{"error":{"code":"PAYMENT_INTEGRITY_DISPUTED","message":"支付完整性存在争议","retryable":false}}`,
			wantCode:      CodePaymentIntegrityDisputed,
			wantRetryable: false,
		},
		{
			name:          "not found or cross project",
			status:        http.StatusNotFound,
			body:          `{"error":{"code":"PAYMENT_ORDER_NOT_FOUND","message":"支付订单不存在","retryable":false}}`,
			wantCode:      CodePaymentOrderNotFound,
			wantRetryable: false,
		},
		{
			name:          "invalid api key",
			status:        http.StatusUnauthorized,
			body:          `{"error":{"code":"INVALID_API_KEY","message":"API credential 无效","retryable":false}}`,
			wantCode:      CodeReceiptAccessDenied,
			wantRetryable: false,
		},
		{
			name:          "insufficient scope for receipt",
			status:        http.StatusForbidden,
			body:          `{"error":{"code":"INSUFFICIENT_SCOPE","message":"缺少 agentpay:order:read 权限","retryable":false}}`,
			wantCode:      CodeInsufficientScope,
			wantRetryable: false,
		},
		{
			name:          "service unavailable retryable",
			status:        http.StatusServiceUnavailable,
			body:          `{"error":{"code":"ORDER_QUERY_UNAVAILABLE","message":"订单查询暂时不可用","retryable":true}}`,
			wantCode:      CodeAgentPayUnavailable,
			wantRetryable: true,
		},
		{
			name:          "non-json 401 unauthorized not retryable",
			status:        http.StatusUnauthorized,
			body:          `<html>401 Unauthorized</html>`,
			wantCode:      CodeReceiptAccessDenied,
			wantRetryable: false,
		},
		{
			name:          "non-json 403 forbidden not retryable",
			status:        http.StatusForbidden,
			body:          ``,
			wantCode:      CodeInsufficientScope,
			wantRetryable: false,
		},
		{
			name:          "non-json 404 not found not retryable",
			status:        http.StatusNotFound,
			body:          `not found`,
			wantCode:      CodePaymentOrderNotFound,
			wantRetryable: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := httpClientFunc(func(*http.Request) (*http.Response, error) {
				return orderHTTPResponse(tc.status, nil, tc.body), nil
			})
			orders, err := NewHTTPPaymentOrderClient("https://agentpay.example", "ak_test", client)
			if err != nil {
				t.Fatal(err)
			}
			_, err = orders.LoadReceipt(context.Background(), "ord_1")
			var sdkErr *SDKError
			if !errors.As(err, &sdkErr) {
				t.Fatalf("expected *SDKError, got %v", err)
			}
			if sdkErr.Code != tc.wantCode || sdkErr.Retryable != tc.wantRetryable {
				t.Fatalf("got code=%s retryable=%v, want code=%s retryable=%v", sdkErr.Code, sdkErr.Retryable, tc.wantCode, tc.wantRetryable)
			}
		})
	}
}

func TestHTTPPaymentOrderClientLoadReceiptRejectsInvalidInputAndPayload(t *testing.T) {
	orders, err := NewHTTPPaymentOrderClient("https://agentpay.example", "ak_test", httpClientFunc(func(*http.Request) (*http.Response, error) {
		return orderHTTPResponse(http.StatusOK, nil, `{"data":{"receipt_version":"1","payment_order_id":"ord_1","payment_identifier":"pay_1","payer_address":"0x1","receiver_address":"0x2","amount":"10","asset":"0x3","network":"eip155:968","scheme":"exact","transfer_method":"permit2","transaction":"0xtx","confirmed_block_number":0,"paid_at":"2026-12-01T10:20:30Z"}}`), nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := orders.LoadReceipt(context.Background(), ""); !errors.Is(err, ErrPaymentOrderClientInvalid) {
		t.Fatalf("expected ErrPaymentOrderClientInvalid for empty id, got %v", err)
	}
	if _, err := orders.LoadReceipt(context.Background(), "ord_1:settle"); !errors.Is(err, ErrPaymentOrderClientInvalid) {
		t.Fatalf("expected ErrPaymentOrderClientInvalid for invalid id, got %v", err)
	}
	if _, err := orders.LoadReceipt(context.Background(), "ord_1"); !errors.Is(err, ErrPaymentOrderClientInvalid) {
		t.Fatalf("expected ErrPaymentOrderClientInvalid for zero block number, got %v", err)
	}
}

func TestHTTPPaymentOrderClientLoadReceiptAmountValidation(t *testing.T) {
	makePayload := func(amount string) string {
		return `{"data":{"receipt_version":"1","payment_order_id":"ord_1","payment_identifier":"pay_1","payer_address":"0x1","receiver_address":"0x2","amount":"` + amount + `","asset":"0x3","network":"eip155:968","scheme":"exact","transfer_method":"permit2","transaction":"0xtx","confirmed_block_number":12,"paid_at":"2026-12-01T10:20:30Z"}}`
	}

	for _, bad := range []string{"", "0", "000", "-10", "1.5", "1e6", "abc", "+10"} {
		t.Run("invalid_"+bad, func(t *testing.T) {
			orders, err := NewHTTPPaymentOrderClient("https://agentpay.example", "ak_test", httpClientFunc(func(*http.Request) (*http.Response, error) {
				return orderHTTPResponse(http.StatusOK, nil, makePayload(bad)), nil
			}))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := orders.LoadReceipt(context.Background(), "ord_1"); !errors.Is(err, ErrPaymentOrderClientInvalid) {
				t.Fatalf("amount %q: expected ErrPaymentOrderClientInvalid, got %v", bad, err)
			}
		})
	}

	// Exceeds int64 max (9223372036854775807), must still be accepted as decimal integer string.
	largeAmount := "1000000000000000000000000"
	orders, err := NewHTTPPaymentOrderClient("https://agentpay.example", "ak_test", httpClientFunc(func(*http.Request) (*http.Response, error) {
		return orderHTTPResponse(http.StatusOK, nil, makePayload(largeAmount)), nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := orders.LoadReceipt(context.Background(), "ord_1")
	if err != nil || receipt.Amount != largeAmount {
		t.Fatalf("large amount failed: receipt=%+v err=%v", receipt, err)
	}
}

func orderHTTPResponse(status int, header http.Header, body string) *http.Response {
	if header == nil {
		header = make(http.Header)
	}
	header.Set("Content-Type", "application/json")
	return &http.Response{StatusCode: status, Header: header, Body: io.NopCloser(strings.NewReader(body))}
}
