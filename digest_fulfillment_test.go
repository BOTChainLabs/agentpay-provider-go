package agentpayprovider

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// legacyThirdPartyFulfillmentClient 验证仅实现旧四方法 FulfillmentClient 的第三方代码无需改动即可编译。
type legacyThirdPartyFulfillmentClient struct{}

func (legacyThirdPartyFulfillmentClient) StartFulfillment(context.Context, StartFulfillmentInput) (FulfillmentStartResult, error) {
	return FulfillmentStartResult{}, nil
}
func (legacyThirdPartyFulfillmentClient) StoreFulfillmentResult(context.Context, StoreFulfillmentResultInput) (StoredFulfillmentResult, error) {
	return StoredFulfillmentResult{}, nil
}
func (legacyThirdPartyFulfillmentClient) CompleteFulfillment(context.Context, CompleteFulfillmentInput) (CompletedFulfillment, error) {
	return CompletedFulfillment{}, nil
}
func (legacyThirdPartyFulfillmentClient) FailFulfillment(context.Context, FailFulfillmentInput) (FailedFulfillment, error) {
	return FailedFulfillment{}, nil
}

var _ FulfillmentClient = legacyThirdPartyFulfillmentClient{}
var _ DigestFulfillmentClient = (*HTTPPaymentOrderClient)(nil)

type fakeDigestFulfillmentClient struct {
	mu               sync.Mutex
	startFn          func(context.Context, StartFulfillmentInput) (FulfillmentStartResult, error)
	completeDigestFn func(context.Context, CompleteDigestFulfillmentInput) (CompletedDigestFulfillment, error)
	renewFn          func(context.Context, RenewFulfillmentLeaseInput) (RenewedFulfillmentLease, error)
	failFn           func(context.Context, FailFulfillmentInput) (FailedFulfillment, error)
	storeCalls       int
	startIn          []StartFulfillmentInput
	completeDigestIn []CompleteDigestFulfillmentInput
	renewIn          []RenewFulfillmentLeaseInput
	failIn           []FailFulfillmentInput
}

func (f *fakeDigestFulfillmentClient) StartFulfillment(ctx context.Context, input StartFulfillmentInput) (FulfillmentStartResult, error) {
	f.mu.Lock()
	f.startIn = append(f.startIn, input)
	f.mu.Unlock()
	if f.startFn != nil {
		return f.startFn(ctx, input)
	}
	return FulfillmentStartResult{
		PaymentOrderID:    input.PaymentOrderID,
		PaymentIdentifier: "pay_123",
		InvocationID:      input.PaymentOrderID,
		Status:            "RUNNING",
		AttemptCount:      1,
		RequestHash:       input.RequestHash,
		LeaseToken:        "ful_lease_1",
		LeaseExpiresAt:    time.Now().Add(2 * time.Minute),
		LeaseVersion:      1,
	}, nil
}

func (f *fakeDigestFulfillmentClient) StoreFulfillmentResult(context.Context, StoreFulfillmentResultInput) (StoredFulfillmentResult, error) {
	f.mu.Lock()
	f.storeCalls++
	f.mu.Unlock()
	return StoredFulfillmentResult{}, errors.New("StoreFulfillmentResult must never be called on DIGEST path")
}

func (f *fakeDigestFulfillmentClient) CompleteDigestFulfillment(ctx context.Context, input CompleteDigestFulfillmentInput) (CompletedDigestFulfillment, error) {
	f.mu.Lock()
	f.completeDigestIn = append(f.completeDigestIn, input)
	f.mu.Unlock()
	if f.completeDigestFn != nil {
		return f.completeDigestFn(ctx, input)
	}
	return CompletedDigestFulfillment{
		PaymentOrderID: input.PaymentOrderID,
		Status:         "SUCCEEDED",
		ResultHash:     input.ResultHash,
		FinishedAt:     time.Now().UTC(),
	}, nil
}

func (f *fakeDigestFulfillmentClient) RenewFulfillmentLease(ctx context.Context, input RenewFulfillmentLeaseInput) (RenewedFulfillmentLease, error) {
	f.mu.Lock()
	f.renewIn = append(f.renewIn, input)
	f.mu.Unlock()
	if f.renewFn != nil {
		return f.renewFn(ctx, input)
	}
	return RenewedFulfillmentLease{
		PaymentOrderID: input.PaymentOrderID,
		Status:         "RUNNING",
		AttemptCount:   1,
		LeaseToken:     input.LeaseToken,
		LeaseExpiresAt: time.Now().Add(2 * time.Minute),
		LeaseVersion:   input.LeaseVersion + 1,
	}, nil
}

func (f *fakeDigestFulfillmentClient) FailFulfillment(ctx context.Context, input FailFulfillmentInput) (FailedFulfillment, error) {
	f.mu.Lock()
	f.failIn = append(f.failIn, input)
	f.mu.Unlock()
	if f.failFn != nil {
		return f.failFn(ctx, input)
	}
	return FailedFulfillment{PaymentOrderID: input.PaymentOrderID, Status: "RETRYABLE", AttemptCount: 1}, nil
}

func confirmedPaymentForDigestTest() PaymentOrchestrationResult {
	reqHash := strings.Repeat("a", 64)
	return PaymentOrchestrationResult{
		State: SettlementConfirmed,
		Order: PreparedPaymentOrder{
			PaymentOrderID: "ord_digest_001",
			PaymentStatus:  "PAID",
		},
		RequestBinding: RequestBinding{RequestHash: reqHash},
		Settlement: SettlementResult{
			State:           SettlementConfirmed,
			PaymentOrderID:  "ord_digest_001",
			PaymentResponse: "cGF5bWVudC1yZXNwb25zZS1yZWFs",
		},
	}
}

// statefulFulfillmentIdemServer 精确复刻 agentpay-service 的 RequireIdempotency 中间件与
// fulfillment.Service 的 DIGEST 租约状态机：
//   - 按 (apiKey, method, path, idempotencyKey) 记录 PROCESSING / COMPLETED / FAILED
//   - 同键异 body → 409 IDEMPOTENCY_KEY_REUSED (retryable=false)
//   - 同键并发处理中 → 409 IDEMPOTENCY_IN_PROGRESS (retryable=true)
//   - <500 响应（含 200 RUNNING 与 409）持久化并原样重放；>=500 标为 FAILED 允许重跑
type statefulFulfillmentIdemServer struct {
	mu               sync.Mutex
	nowFn            func() time.Time
	ttl              time.Duration
	maxDur           time.Duration
	idem             map[string]*idemEntry
	orders           map[string]*serverExecState
	failCalls        int
	dropCompleteOnce atomic.Bool
}

type idemEntry struct {
	bodyHash string
	status   string // PROCESSING, COMPLETED, FAILED
	httpCode int
	respBody []byte
}

type serverExecState struct {
	requestHash  string
	mode         string
	status       string // PENDING, RUNNING, SUCCEEDED, RETRYABLE, COMPENSATION_REQUIRED
	leaseToken   string
	leaseExpires time.Time
	leaseVersion int64
	attemptCount int
	maxAttempts  int
	startedAt    time.Time
	resultHash   string
	finishedAt   time.Time
	tokenSeq     int
}

func newStatefulFulfillmentIdemServer(nowFn func() time.Time, ttl, maxDur time.Duration) *statefulFulfillmentIdemServer {
	if nowFn == nil {
		nowFn = time.Now
	}
	return &statefulFulfillmentIdemServer{
		nowFn:  nowFn,
		ttl:    ttl,
		maxDur: maxDur,
		idem:   make(map[string]*idemEntry),
		orders: make(map[string]*serverExecState),
	}
}

func (s *statefulFulfillmentIdemServer) seedOrder(orderID, requestHash, mode string) {
	s.seedOrderWithMaxAttempts(orderID, requestHash, mode, 0)
}

func (s *statefulFulfillmentIdemServer) seedOrderWithMaxAttempts(orderID, requestHash, mode string, maxAttempts int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.orders[orderID] = &serverExecState{
		requestHash: requestHash,
		mode:        mode,
		status:      "PENDING",
		maxAttempts: maxAttempts,
	}
}

func (s *statefulFulfillmentIdemServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	apiKey := strings.TrimSpace(r.Header.Get("X-API-Key"))
	if apiKey == "" {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":{"code":"INVALID_API_KEY","message":"unauthorized","retryable":false}}`))
		return
	}
	idemKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if idemKey == "" || len(idemKey) > 128 {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":{"code":"INVALID_IDEMPOTENCY_KEY","message":"missing idempotency key","retryable":false}}`))
		return
	}
	rawBody, err := io.ReadAll(r.Body)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	sum := sha256.Sum256(rawBody)
	bodyHash := hex.EncodeToString(sum[:])
	scope := apiKey + "|" + r.Method + "|" + r.URL.Path + "|" + idemKey

	s.mu.Lock()
	if existing, ok := s.idem[scope]; ok {
		if existing.bodyHash != bodyHash {
			s.mu.Unlock()
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"error":{"code":"IDEMPOTENCY_KEY_REUSED","message":"idempotency key reused with different body","retryable":false}}`))
			return
		}
		if existing.status == "COMPLETED" {
			code, body := existing.httpCode, append([]byte(nil), existing.respBody...)
			s.mu.Unlock()
			w.WriteHeader(code)
			_, _ = w.Write(body)
			return
		}
		if existing.status == "PROCESSING" {
			s.mu.Unlock()
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"error":{"code":"IDEMPOTENCY_IN_PROGRESS","message":"in progress","retryable":true}}`))
			return
		}
		existing.status = "PROCESSING"
	} else {
		s.idem[scope] = &idemEntry{bodyHash: bodyHash, status: "PROCESSING"}
	}
	s.mu.Unlock()

	code, respObj := s.dispatch(r.URL.Path, rawBody)
	respBytes, _ := json.Marshal(respObj)

	s.mu.Lock()
	entry := s.idem[scope]
	if code >= 500 {
		entry.status = "FAILED"
	} else {
		entry.status = "COMPLETED"
		entry.httpCode = code
		entry.respBody = append([]byte(nil), respBytes...)
	}
	s.mu.Unlock()

	if strings.HasSuffix(r.URL.Path, ":complete-digest-fulfillment") && code == http.StatusOK && s.dropCompleteOnce.CompareAndSwap(true, false) {
		if hj, ok := w.(http.Hijacker); ok {
			if conn, _, err := hj.Hijack(); err == nil {
				_ = conn.Close()
				return
			}
		}
	}

	w.WriteHeader(code)
	_, _ = w.Write(respBytes)
}

func (s *statefulFulfillmentIdemServer) dispatch(path string, rawBody []byte) (int, map[string]any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.nowFn().UTC()

	idx := strings.LastIndex(path, "/")
	lastSeg := path[idx+1:]
	colonIdx := strings.Index(lastSeg, ":")
	if colonIdx <= 0 {
		return http.StatusNotFound, errPayload("ROUTE_NOT_FOUND", false)
	}
	orderID, action := lastSeg[:colonIdx], lastSeg[colonIdx:]
	st, ok := s.orders[orderID]
	if !ok {
		return http.StatusNotFound, errPayload("PAYMENT_ORDER_NOT_FOUND", false)
	}

	switch action {
	case ":start-fulfillment":
		var in struct {
			RequestHash string `json:"request_hash"`
		}
		_ = json.Unmarshal(rawBody, &in)
		if in.RequestHash != st.requestHash {
			return http.StatusConflict, errPayload("REQUEST_HASH_MISMATCH", false)
		}
		if st.status == "SUCCEEDED" {
			return http.StatusOK, map[string]any{
				"data": map[string]any{
					"payment_order_id":   orderID,
					"payment_identifier": "pay_" + orderID,
					"invocation_id":      orderID,
					"fulfillment_status": "SUCCEEDED",
					"attempt_count":      st.attemptCount,
					"request_hash":       st.requestHash,
					"result_hash":        st.resultHash,
					"finished_at":        st.finishedAt.Format(time.RFC3339),
				},
			}
		}
		if st.status == "COMPENSATION_REQUIRED" {
			return http.StatusConflict, errPayload("FULFILLMENT_COMPENSATION_REQUIRED", false)
		}
		if st.status == "RUNNING" && st.leaseExpires.After(now) {
			return http.StatusConflict, errPayload("FULFILLMENT_LEASE_HELD", true)
		}
		if st.maxAttempts > 0 && st.attemptCount >= st.maxAttempts {
			return http.StatusConflict, errPayload("FULFILLMENT_ATTEMPTS_EXHAUSTED", false)
		}
		st.tokenSeq++
		st.attemptCount++
		st.leaseVersion++
		st.status = "RUNNING"
		st.leaseToken = fmt.Sprintf("ful_tok_%d", st.tokenSeq)
		st.leaseExpires = now.Add(s.ttl)
		if st.startedAt.IsZero() {
			st.startedAt = now
		}
		return http.StatusOK, map[string]any{
			"data": map[string]any{
				"payment_order_id":   orderID,
				"payment_identifier": "pay_" + orderID,
				"invocation_id":      orderID,
				"fulfillment_status": "RUNNING",
				"attempt_count":      st.attemptCount,
				"request_hash":       st.requestHash,
				"fulfillment_lease": map[string]any{
					"token":      st.leaseToken,
					"expires_at": st.leaseExpires.Format(time.RFC3339Nano),
					"version":    st.leaseVersion,
				},
			},
		}

	case ":complete-digest-fulfillment":
		if st.mode != FulfillmentModeDigest {
			return http.StatusConflict, errPayload("FULFILLMENT_MODE_MISMATCH", false)
		}
		var in map[string]any
		if err := json.Unmarshal(rawBody, &in); err != nil || len(in) != 2 {
			return http.StatusBadRequest, errPayload("INVALID_FULFILLMENT_REQUEST", false)
		}
		tok, _ := in["fulfillment_lease_token"].(string)
		rHash, _ := in["result_hash"].(string)
		if tok != st.leaseToken {
			return http.StatusConflict, errPayload("FULFILLMENT_LEASE_INVALID", false)
		}
		if st.status == "SUCCEEDED" {
			if st.resultHash == rHash {
				return http.StatusOK, map[string]any{
					"data": map[string]any{
						"payment_order_id":   orderID,
						"fulfillment_status": "SUCCEEDED",
						"result_hash":        st.resultHash,
						"finished_at":        st.finishedAt.Format(time.RFC3339),
					},
				}
			}
			return http.StatusConflict, errPayload("FULFILLMENT_RESULT_CONFLICT", false)
		}
		if st.status != "RUNNING" {
			return http.StatusConflict, errPayload("FULFILLMENT_LEASE_INVALID", false)
		}
		if !st.leaseExpires.After(now) {
			return http.StatusConflict, errPayload("FULFILLMENT_LEASE_EXPIRED", true)
		}
		st.status = "SUCCEEDED"
		st.resultHash = rHash
		st.finishedAt = now
		return http.StatusOK, map[string]any{
			"data": map[string]any{
				"payment_order_id":   orderID,
				"fulfillment_status": "SUCCEEDED",
				"result_hash":        st.resultHash,
				"finished_at":        st.finishedAt.Format(time.RFC3339),
			},
		}

	case ":renew-fulfillment":
		var in struct {
			LeaseToken   string `json:"fulfillment_lease_token"`
			LeaseVersion int64  `json:"lease_version"`
		}
		_ = json.Unmarshal(rawBody, &in)
		if st.status != "RUNNING" || in.LeaseToken != st.leaseToken {
			return http.StatusConflict, errPayload("FULFILLMENT_LEASE_INVALID", false)
		}
		if !st.leaseExpires.After(now) {
			return http.StatusConflict, errPayload("FULFILLMENT_LEASE_EXPIRED", true)
		}
		if in.LeaseVersion != st.leaseVersion {
			return http.StatusConflict, errPayload("STATE_VERSION_CONFLICT", true)
		}
		deadline := st.startedAt.Add(s.maxDur)
		if !now.Before(deadline) {
			return http.StatusConflict, errPayload("FULFILLMENT_MAX_DURATION_EXCEEDED", false)
		}
		nextExp := now.Add(s.ttl)
		if nextExp.After(deadline) {
			nextExp = deadline
		}
		st.leaseExpires = nextExp
		st.leaseVersion++
		return http.StatusOK, map[string]any{
			"data": map[string]any{
				"payment_order_id":   orderID,
				"fulfillment_status": "RUNNING",
				"attempt_count":      st.attemptCount,
				"fulfillment_lease": map[string]any{
					"token":      st.leaseToken,
					"expires_at": st.leaseExpires.Format(time.RFC3339Nano),
					"version":    st.leaseVersion,
				},
			},
		}

	case ":fail-fulfillment":
		s.failCalls++
		var in struct {
			LeaseToken string `json:"fulfillment_lease_token"`
			Retryable  bool   `json:"retryable"`
		}
		_ = json.Unmarshal(rawBody, &in)
		if st.status != "RUNNING" || in.LeaseToken != st.leaseToken {
			return http.StatusConflict, errPayload("FULFILLMENT_LEASE_INVALID", false)
		}
		if in.Retryable && (st.maxAttempts <= 0 || st.attemptCount < st.maxAttempts) {
			st.status = "RETRYABLE"
		} else {
			st.status = "COMPENSATION_REQUIRED"
		}
		st.leaseVersion++
		return http.StatusOK, map[string]any{
			"data": map[string]any{
				"payment_order_id":   orderID,
				"fulfillment_status": st.status,
				"attempt_count":      st.attemptCount,
			},
		}
	default:
		return http.StatusNotFound, errPayload("ROUTE_NOT_FOUND", false)
	}
}

func errPayload(code string, retryable bool) map[string]any {
	return map[string]any{
		"error": map[string]any{
			"code":      code,
			"message":   code,
			"retryable": retryable,
		},
	}
}

func TestHTTPPaymentOrderClientDigestCompleteAndRenewContract(t *testing.T) {
	resultHash := fulfillmentBodyHash([]byte(`{"answer":"ok"}`))
	var sawCompletePayload map[string]any
	var sawRenewPayload map[string]any
	var sawIdempotencyKeys []string

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sawIdempotencyKeys = append(sawIdempotencyKeys, r.Header.Get("Idempotency-Key"))
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, ":start-fulfillment"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"payment_order_id":   "ord_digest_001",
					"payment_identifier": "pay_digest_001",
					"invocation_id":      "ord_digest_001",
					"fulfillment_status": "RUNNING",
					"attempt_count":      1,
					"request_hash":       strings.Repeat("a", 64),
					"fulfillment_lease": map[string]any{
						"token":      "ful_tok_1",
						"expires_at": "2026-12-01T08:02:00Z",
						"version":    1,
					},
				},
			})
		case strings.HasSuffix(r.URL.Path, ":renew-fulfillment"):
			_ = json.NewDecoder(r.Body).Decode(&sawRenewPayload)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"payment_order_id":   "ord_digest_001",
					"fulfillment_status": "RUNNING",
					"attempt_count":      1,
					"fulfillment_lease": map[string]any{
						"token":      "ful_tok_1",
						"expires_at": "2026-12-01T08:04:00Z",
						"version":    2,
					},
				},
			})
		case strings.HasSuffix(r.URL.Path, ":complete-digest-fulfillment"):
			_ = json.NewDecoder(r.Body).Decode(&sawCompletePayload)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"payment_order_id":   "ord_digest_001",
					"fulfillment_status": "SUCCEEDED",
					"result_hash":        resultHash,
					"finished_at":        "2026-12-01T08:03:00Z",
				},
			})
		default:
			t.Fatalf("unexpected path: %s", r.URL.Path)
		}
	}))
	defer server.Close()

	client, err := NewHTTPPaymentOrderClient(server.URL, "ak_test_provider", server.Client())
	if err != nil {
		t.Fatalf("NewHTTPPaymentOrderClient: %v", err)
	}

	start, err := client.StartFulfillment(context.Background(), StartFulfillmentInput{
		PaymentOrderID: "ord_digest_001",
		RequestHash:    strings.Repeat("a", 64),
		IdempotencyKey: "idem_start_1",
	})
	if err != nil {
		t.Fatalf("StartFulfillment: %v", err)
	}
	if start.LeaseVersion != 1 || start.LeaseToken != "ful_tok_1" {
		t.Fatalf("unexpected start lease: %+v", start)
	}

	renewed, err := client.RenewFulfillmentLease(context.Background(), RenewFulfillmentLeaseInput{
		PaymentOrderID: "ord_digest_001",
		LeaseToken:     start.LeaseToken,
		LeaseVersion:   start.LeaseVersion,
		IdempotencyKey: "idem_renew_1",
	})
	if err != nil {
		t.Fatalf("RenewFulfillmentLease: %v", err)
	}
	if renewed.LeaseVersion != 2 || renewed.LeaseToken != "ful_tok_1" {
		t.Fatalf("unexpected renewed lease: %+v", renewed)
	}
	if len(sawRenewPayload) != 2 || sawRenewPayload["fulfillment_lease_token"] != "ful_tok_1" {
		t.Fatalf("unexpected renew payload: %#v", sawRenewPayload)
	}

	completed, err := client.CompleteDigestFulfillment(context.Background(), CompleteDigestFulfillmentInput{
		PaymentOrderID: "ord_digest_001",
		LeaseToken:     start.LeaseToken,
		ResultHash:     resultHash,
		IdempotencyKey: "idem_complete_1",
	})
	if err != nil {
		t.Fatalf("CompleteDigestFulfillment: %v", err)
	}
	if completed.Status != "SUCCEEDED" || completed.ResultHash != resultHash {
		t.Fatalf("unexpected completed: %+v", completed)
	}
	if len(sawCompletePayload) != 2 || sawCompletePayload["fulfillment_lease_token"] != "ful_tok_1" || sawCompletePayload["result_hash"] != resultHash {
		t.Fatalf("digest complete payload violated whitelist: %#v", sawCompletePayload)
	}
	if _, hasBody := sawCompletePayload["body_base64"]; hasBody {
		t.Fatalf("body_base64 must not be sent")
	}
	if _, hasCacheKey := sawCompletePayload["result_cache_key"]; hasCacheKey {
		t.Fatalf("result_cache_key must not be sent")
	}
	if len(sawIdempotencyKeys) != 3 {
		t.Fatalf("expected 3 idempotency keys, got %d", len(sawIdempotencyKeys))
	}
}

func TestHTTPPaymentOrderClientStartFulfillmentDigestReusedAndErrorMapping(t *testing.T) {
	resultHash := strings.Repeat("b", 64)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, ":start-fulfillment"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"payment_order_id":   "ord_digest_reused",
					"payment_identifier": "pay_digest_reused",
					"invocation_id":      "ord_digest_reused",
					"fulfillment_status": "SUCCEEDED",
					"attempt_count":      1,
					"request_hash":       strings.Repeat("a", 64),
					"result_hash":        resultHash,
					"finished_at":        "2026-12-01T08:03:00Z",
				},
			})
		case strings.HasSuffix(r.URL.Path, ":complete-digest-fulfillment"):
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"error": map[string]any{
					"code":      "FULFILLMENT_MODE_MISMATCH",
					"message":   "body order cannot use digest complete",
					"retryable": false,
				},
			})
		case strings.HasSuffix(r.URL.Path, ":renew-fulfillment"):
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"error": map[string]any{
					"code":      "FULFILLMENT_MAX_DURATION_EXCEEDED",
					"message":   "max duration exceeded",
					"retryable": false,
				},
			})
		}
	}))
	defer server.Close()

	client, err := NewHTTPPaymentOrderClient(server.URL, "ak_test", server.Client())
	if err != nil {
		t.Fatalf("NewHTTPPaymentOrderClient: %v", err)
	}

	start, err := client.StartFulfillment(context.Background(), StartFulfillmentInput{
		PaymentOrderID: "ord_digest_reused",
		RequestHash:    strings.Repeat("a", 64),
		IdempotencyKey: "idem_reused",
	})
	if err != nil {
		t.Fatalf("StartFulfillment reused digest: %v", err)
	}
	if !start.Reused || start.ResultHash != resultHash || start.ResultCacheKey != "" {
		t.Fatalf("unexpected reused digest start: %+v", start)
	}

	_, err = client.CompleteDigestFulfillment(context.Background(), CompleteDigestFulfillmentInput{
		PaymentOrderID: "ord_digest_reused",
		LeaseToken:     "ful_tok",
		ResultHash:     resultHash,
		IdempotencyKey: "idem_mismatch",
	})
	var sdkErr *SDKError
	if !errors.As(err, &sdkErr) || sdkErr.Code != CodeFulfillmentModeMismatch || sdkErr.Retryable {
		t.Fatalf("expected CodeFulfillmentModeMismatch, got %v", err)
	}

	_, err = client.RenewFulfillmentLease(context.Background(), RenewFulfillmentLeaseInput{
		PaymentOrderID: "ord_digest_reused",
		LeaseToken:     "ful_tok",
		LeaseVersion:   1,
		IdempotencyKey: "idem_maxdur",
	})
	if !errors.As(err, &sdkErr) || sdkErr.Code != CodeFulfillmentLeaseLost || sdkErr.Retryable {
		t.Fatalf("expected CodeFulfillmentLeaseLost, got %v", err)
	}
}

// 覆盖 P1 #1：用真实幂等语义验证同凭证并发 Start、Complete 响应丢失终态探查、跨租约补交摘要。
func TestDigestFulfillmentWithRealIdempotencyConcurrentStartLostResponseAndCrossLease(t *testing.T) {
	reqHash := strings.Repeat("a", 64)

	t.Run("ConcurrentStartSameCredentialDoesNotReplayLeaseOrDoubleExecute", func(t *testing.T) {
		idemSrv := newStatefulFulfillmentIdemServer(time.Now, 2*time.Minute, 30*time.Minute)
		idemSrv.seedOrder("ord_conc_1", reqHash, FulfillmentModeDigest)
		ts := httptest.NewServer(idemSrv)
		defer ts.Close()

		client, err := NewHTTPPaymentOrderClient(ts.URL, "ak_same_cred", ts.Client())
		if err != nil {
			t.Fatal(err)
		}
		store := NewMemoryFulfillmentResultStore()
		orch := DigestFulfillmentOrchestrator{
			Fulfillment:     client,
			Results:         store,
			FulfillmentMode: FulfillmentModeDigest,
		}
		payment := confirmedPaymentForDigestTest()
		payment.Order.PaymentOrderID = "ord_conc_1"
		payment.Settlement.PaymentOrderID = "ord_conc_1"

		var execCount atomic.Int32
		enteredExec := make(chan struct{})
		releaseExec := make(chan struct{})

		var wg sync.WaitGroup
		wg.Add(1)
		var firstOutcome FulfillmentOutcome
		var firstErr error
		go func() {
			defer wg.Done()
			req := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", strings.NewReader(`{"q":1}`))
			firstOutcome, firstErr = orch.FulfillJSON(context.Background(), req, payment, func(context.Context, DigestFulfillmentInvocation, *http.Request) (FulfillmentResult, error) {
				execCount.Add(1)
				close(enteredExec)
				<-releaseExec
				return FulfillmentResult{StatusCode: http.StatusOK, Body: []byte(`{"ok":true}`)}, nil
			})
		}()

		<-enteredExec
		// 第二个并发请求在本地回放尚未保存时到达：不能拿到重放的 RUNNING 租约，必须返回 CodeFulfillmentInProgress。
		req2 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", strings.NewReader(`{"q":1}`))
		_, secondErr := orch.FulfillJSON(context.Background(), req2, payment, func(context.Context, DigestFulfillmentInvocation, *http.Request) (FulfillmentResult, error) {
			execCount.Add(1)
			return FulfillmentResult{StatusCode: http.StatusOK, Body: []byte(`{"ok":true}`)}, nil
		})
		var sdkErr *SDKError
		if !errors.As(secondErr, &sdkErr) || sdkErr.Code != CodeFulfillmentInProgress {
			t.Fatalf("second concurrent caller should receive CodeFulfillmentInProgress, got %v", secondErr)
		}

		close(releaseExec)
		wg.Wait()
		if firstErr != nil || firstOutcome.FulfillmentStatus != "SUCCEEDED" {
			t.Fatalf("first outcome=%+v err=%v", firstOutcome, firstErr)
		}
		if execCount.Load() != 1 {
			t.Fatalf("executor must run exactly once, got %d", execCount.Load())
		}

		// 第三次同订单请求：必须走 Reused 回放且不二次执行业务。
		req3 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", strings.NewReader(`{"q":1}`))
		reused, err := orch.FulfillJSON(context.Background(), req3, payment, func(context.Context, DigestFulfillmentInvocation, *http.Request) (FulfillmentResult, error) {
			execCount.Add(1)
			return FulfillmentResult{}, nil
		})
		if err != nil || !reused.Reused || string(reused.Result.Body) != `{"ok":true}` || execCount.Load() != 1 {
			t.Fatalf("reused=%+v err=%v exec=%d", reused, err, execCount.Load())
		}
	})

	t.Run("CompleteResponseLostConvergesViaFreshStartProbe", func(t *testing.T) {
		idemSrv := newStatefulFulfillmentIdemServer(time.Now, 2*time.Minute, 30*time.Minute)
		idemSrv.seedOrder("ord_lost_resp", reqHash, FulfillmentModeDigest)
		idemSrv.dropCompleteOnce.Store(true)
		ts := httptest.NewServer(idemSrv)
		defer ts.Close()

		client, err := NewHTTPPaymentOrderClient(ts.URL, "ak_same_cred", ts.Client())
		if err != nil {
			t.Fatal(err)
		}
		orch := DigestFulfillmentOrchestrator{
			Fulfillment:     client,
			Results:         NewMemoryFulfillmentResultStore(),
			FulfillmentMode: FulfillmentModeDigest,
		}
		payment := confirmedPaymentForDigestTest()
		payment.Order.PaymentOrderID = "ord_lost_resp"
		payment.Settlement.PaymentOrderID = "ord_lost_resp"

		var execCount int
		recorder := newDeadlineRecorder()
		req := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", strings.NewReader(`{"stream":true}`))
		outcome, err := orch.FulfillSSE(context.Background(), recorder, req, payment, func(_ context.Context, _ DigestFulfillmentInvocation, _ *http.Request, stream *DigestStreamWriter) error {
			execCount++
			_, err := stream.Write([]byte("data: hello\n\n"))
			return err
		})
		if err != nil {
			t.Fatalf("expected convergence via fresh Start probe when Complete response dropped, got %v", err)
		}
		wantBody := "data: hello\n\n" + DefaultSSETerminator
		if outcome.FulfillmentStatus != "SUCCEEDED" || recorder.Body.String() != wantBody || execCount != 1 {
			t.Fatalf("outcome=%+v body=%q exec=%d", outcome, recorder.Body.String(), execCount)
		}
	})

	t.Run("CrossLeaseResubmissionDoesNotTriggerIdempotencyKeyReused", func(t *testing.T) {
		var clockMu sync.Mutex
		now := time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)
		clockFn := func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		}
		advance := func(d time.Duration) {
			clockMu.Lock()
			now = now.Add(d)
			clockMu.Unlock()
		}

		idemSrv := newStatefulFulfillmentIdemServer(clockFn, 2*time.Minute, 30*time.Minute)
		idemSrv.seedOrder("ord_cross_lease", reqHash, FulfillmentModeDigest)
		ts := httptest.NewServer(idemSrv)
		defer ts.Close()

		httpClient, err := NewHTTPPaymentOrderClient(ts.URL, "ak_same_cred", ts.Client())
		if err != nil {
			t.Fatal(err)
		}
		// 包装一层在首次 CompleteDigest 到达服务端前让服务端租约过期，模拟网络延迟导致的跨租约恢复。
		expireOnceOnComplete := true
		wrapped := &fakeDigestFulfillmentClient{
			startFn: httpClient.StartFulfillment,
			renewFn: httpClient.RenewFulfillmentLease,
			failFn:  httpClient.FailFulfillment,
			completeDigestFn: func(ctx context.Context, in CompleteDigestFulfillmentInput) (CompletedDigestFulfillment, error) {
				if expireOnceOnComplete {
					expireOnceOnComplete = false
					// 服务端时钟推进过租约有效期，使 ful_tok_1 的 complete 返回 409 FULFILLMENT_LEASE_EXPIRED 并被幂等表缓存。
					idemSrv.mu.Lock()
					if st := idemSrv.orders[in.PaymentOrderID]; st != nil {
						st.leaseExpires = clockFn().Add(-time.Second)
					}
					idemSrv.mu.Unlock()
				}
				return httpClient.CompleteDigestFulfillment(ctx, in)
			},
		}

		store := NewMemoryFulfillmentResultStore()
		orch := DigestFulfillmentOrchestrator{
			Fulfillment:     wrapped,
			Results:         store,
			FulfillmentMode: FulfillmentModeDigest,
			Clock:           clockFn,
		}
		payment := confirmedPaymentForDigestTest()
		payment.Order.PaymentOrderID = "ord_cross_lease"
		payment.Settlement.PaymentOrderID = "ord_cross_lease"

		execCount := 0
		rec1 := newDeadlineRecorder()
		req1 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", strings.NewReader(`{"stream":true}`))
		_, err = orch.FulfillSSE(context.Background(), rec1, req1, payment, func(_ context.Context, _ DigestFulfillmentInvocation, _ *http.Request, stream *DigestStreamWriter) error {
			execCount++
			_, wErr := stream.Write([]byte("data: token1\n\n"))
			return wErr
		})
		var sdkErr *SDKError
		if !errors.As(err, &sdkErr) || sdkErr.Code != CodeFulfillmentLeaseLost {
			t.Fatalf("first attempt should fail with CodeFulfillmentLeaseLost, got %v", err)
		}
		// 首次提交失败时，客户端绝不能收到正常结束标记 [DONE]。
		if strings.Contains(rec1.Body.String(), DefaultSSETerminator) {
			t.Fatalf("client must not receive SSE terminator when CompleteDigest fails: %q", rec1.Body.String())
		}

		// 第二次重试获取新租约 ful_tok_2，并用已持久化结果跨租约补交摘要（不能触发 IDEMPOTENCY_KEY_REUSED，也不能二次执行业务）。
		advance(5 * time.Second)
		rec2 := newDeadlineRecorder()
		req2 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", strings.NewReader(`{"stream":true}`))
		outcome2, err := orch.FulfillSSE(context.Background(), rec2, req2, payment, func(_ context.Context, _ DigestFulfillmentInvocation, _ *http.Request, _ *DigestStreamWriter) error {
			execCount++
			return errors.New("executor must not run on cross-lease recovery")
		})
		if err != nil {
			t.Fatalf("second attempt cross-lease recovery failed: %v", err)
		}
		wantSSE := "data: token1\n\n" + DefaultSSETerminator
		if outcome2.FulfillmentStatus != "SUCCEEDED" || rec2.Body.String() != wantSSE || execCount != 1 {
			t.Fatalf("outcome2=%+v body=%q execCount=%d", outcome2, rec2.Body.String(), execCount)
		}
	})
}

// 覆盖 P1 #2：正常结束标记由编排器在保存与摘要提交成功后才写出；保存失败、提交失败、executor 越权写结束标记均不会泄露给客户端。
func TestDigestFulfillmentSSETerminatorOrderingAndFailureSuppression(t *testing.T) {
	payment := confirmedPaymentForDigestTest()

	t.Run("TerminatorWrittenOnlyAfterCompleteDigestSucceeds", func(t *testing.T) {
		recorder := newDeadlineRecorder()
		var bodyDuringComplete string
		fakeClient := &fakeDigestFulfillmentClient{
			completeDigestFn: func(_ context.Context, input CompleteDigestFulfillmentInput) (CompletedDigestFulfillment, error) {
				bodyDuringComplete = recorder.Body.String()
				return CompletedDigestFulfillment{
					PaymentOrderID: input.PaymentOrderID,
					Status:         "SUCCEEDED",
					ResultHash:     input.ResultHash,
					FinishedAt:     time.Now().UTC(),
				}, nil
			},
		}
		orch := DigestFulfillmentOrchestrator{
			Fulfillment:     fakeClient,
			Results:         NewMemoryFulfillmentResultStore(),
			FulfillmentMode: FulfillmentModeDigest,
		}
		req := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		outcome, err := orch.FulfillSSE(context.Background(), recorder, req, payment, func(_ context.Context, _ DigestFulfillmentInvocation, _ *http.Request, stream *DigestStreamWriter) error {
			if got := recorder.Header().Get(PaymentResponseHeader); got != payment.Settlement.PaymentResponse {
				t.Fatalf("PAYMENT-RESPONSE must be present before first SSE event, got %q", got)
			}
			_, wErr := stream.Write([]byte("data: event-1\n\n"))
			return wErr
		})
		if err != nil {
			t.Fatalf("FulfillSSE: %v", err)
		}
		if strings.Contains(bodyDuringComplete, DefaultSSETerminator) {
			t.Fatalf("SSE terminator was written BEFORE CompleteDigestFulfillment completed: %q", bodyDuringComplete)
		}
		wantFull := "data: event-1\n\n" + DefaultSSETerminator
		if recorder.Body.String() != wantFull || outcome.FulfillmentStatus != "SUCCEEDED" {
			t.Fatalf("body=%q outcome=%+v", recorder.Body.String(), outcome)
		}
		if fakeClient.completeDigestIn[0].ResultHash != fulfillmentBodyHash([]byte(wantFull)) {
			t.Fatalf("submitted hash does not cover SSE terminator")
		}
	})

	t.Run("SaveFailureSuppressesTerminator", func(t *testing.T) {
		recorder := newDeadlineRecorder()
		fakeClient := &fakeDigestFulfillmentClient{}
		orch := DigestFulfillmentOrchestrator{
			Fulfillment:     fakeClient,
			Results:         failingSaveStore{err: errors.New("disk full")},
			FulfillmentMode: FulfillmentModeDigest,
		}
		req := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		_, err := orch.FulfillSSE(context.Background(), recorder, req, payment, func(_ context.Context, _ DigestFulfillmentInvocation, _ *http.Request, stream *DigestStreamWriter) error {
			_, wErr := stream.Write([]byte("data: partial\n\n"))
			return wErr
		})
		if err == nil {
			t.Fatalf("expected error when Results.Save fails")
		}
		if strings.Contains(recorder.Body.String(), DefaultSSETerminator) {
			t.Fatalf("client must not receive SSE terminator when Results.Save fails: %q", recorder.Body.String())
		}
		if len(fakeClient.completeDigestIn) != 0 || len(fakeClient.failIn) != 1 {
			t.Fatalf("complete=%d fail=%d", len(fakeClient.completeDigestIn), len(fakeClient.failIn))
		}
	})

	t.Run("CompleteDigestFailureSuppressesTerminator", func(t *testing.T) {
		recorder := newDeadlineRecorder()
		calls := 0
		fakeClient := &fakeDigestFulfillmentClient{
			startFn: func(_ context.Context, input StartFulfillmentInput) (FulfillmentStartResult, error) {
				calls++
				if calls == 1 {
					return FulfillmentStartResult{
						PaymentOrderID:    input.PaymentOrderID,
						PaymentIdentifier: "pay_1",
						InvocationID:      input.PaymentOrderID,
						Status:            "RUNNING",
						AttemptCount:      1,
						RequestHash:       input.RequestHash,
						LeaseToken:        "ful_1",
						LeaseExpiresAt:    time.Now().Add(2 * time.Minute),
						LeaseVersion:      1,
					}, nil
				}
				return FulfillmentStartResult{}, &SDKError{Code: CodeFulfillmentInProgress, Retryable: true}
			},
			completeDigestFn: func(context.Context, CompleteDigestFulfillmentInput) (CompletedDigestFulfillment, error) {
				return CompletedDigestFulfillment{}, &SDKError{Code: CodeAgentPayUnavailable, Retryable: true}
			},
		}
		orch := DigestFulfillmentOrchestrator{
			Fulfillment:     fakeClient,
			Results:         NewMemoryFulfillmentResultStore(),
			FulfillmentMode: FulfillmentModeDigest,
		}
		req := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		_, err := orch.FulfillSSE(context.Background(), recorder, req, payment, func(_ context.Context, _ DigestFulfillmentInvocation, _ *http.Request, stream *DigestStreamWriter) error {
			_, wErr := stream.Write([]byte("data: partial\n\n"))
			return wErr
		})
		var sdkErr *SDKError
		if !errors.As(err, &sdkErr) || sdkErr.Code != CodeFulfillmentCompletionWait {
			t.Fatalf("expected CodeFulfillmentCompletionWait, got %v", err)
		}
		if strings.Contains(recorder.Body.String(), DefaultSSETerminator) {
			t.Fatalf("client must not receive SSE terminator when CompleteDigest fails: %q", recorder.Body.String())
		}
	})

	t.Run("ExecutorManualTerminatorWriteRejected", func(t *testing.T) {
		recorder := newDeadlineRecorder()
		fakeClient := &fakeDigestFulfillmentClient{}
		orch := DigestFulfillmentOrchestrator{
			Fulfillment:     fakeClient,
			Results:         NewMemoryFulfillmentResultStore(),
			FulfillmentMode: FulfillmentModeDigest,
		}
		req := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		_, err := orch.FulfillSSE(context.Background(), recorder, req, payment, func(_ context.Context, _ DigestFulfillmentInvocation, _ *http.Request, stream *DigestStreamWriter) error {
			if _, wErr := stream.Write([]byte("data: [DO")); wErr != nil {
				return wErr
			}
			_, wErr := stream.Write([]byte("NE]\n\n"))
			return wErr
		})
		if err == nil {
			t.Fatalf("expected error when executor manually writes SSE terminator")
		}
		if strings.Contains(recorder.Body.String(), DefaultSSETerminator) {
			t.Fatalf("manual terminator must not reach client: %q", recorder.Body.String())
		}
		if len(fakeClient.completeDigestIn) != 0 {
			t.Fatalf("CompleteDigest must not be called when executor violated terminator contract")
		}
	})
}

// 覆盖 P1 #3：续租卡死或持续返回可重试错误时，严格按最近一次确认的 expires_at 停止写入并取消执行上下文。
func TestDigestFulfillmentSSEEnforcesConfirmedLeaseDeadlineOnHungOrFailingRenew(t *testing.T) {
	payment := confirmedPaymentForDigestTest()

	t.Run("RenewHangsPastLeaseExpiresAt", func(t *testing.T) {
		fakeClient := &fakeDigestFulfillmentClient{
			startFn: func(_ context.Context, input StartFulfillmentInput) (FulfillmentStartResult, error) {
				return FulfillmentStartResult{
					PaymentOrderID:    input.PaymentOrderID,
					PaymentIdentifier: "pay_1",
					InvocationID:      input.PaymentOrderID,
					Status:            "RUNNING",
					AttemptCount:      1,
					RequestHash:       input.RequestHash,
					LeaseToken:        "ful_hang",
					LeaseExpiresAt:    time.Now().Add(70 * time.Millisecond),
					LeaseVersion:      1,
				}, nil
			},
			renewFn: func(ctx context.Context, _ RenewFulfillmentLeaseInput) (RenewedFulfillmentLease, error) {
				<-ctx.Done()
				return RenewedFulfillmentLease{}, ctx.Err()
			},
		}
		orch := DigestFulfillmentOrchestrator{
			Fulfillment:     fakeClient,
			Results:         NewMemoryFulfillmentResultStore(),
			FulfillmentMode: FulfillmentModeDigest,
			RenewInterval:   15 * time.Millisecond,
		}
		recorder := newDeadlineRecorder()
		req := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		var postExpiryWriteErr error
		_, err := orch.FulfillSSE(context.Background(), recorder, req, payment, func(execCtx context.Context, _ DigestFulfillmentInvocation, _ *http.Request, stream *DigestStreamWriter) error {
			if _, wErr := stream.Write([]byte("data: before-expiry\n\n")); wErr != nil {
				return wErr
			}
			select {
			case <-execCtx.Done():
				_, postExpiryWriteErr = stream.Write([]byte("data: after-expiry\n\n"))
				return execCtx.Err()
			case <-time.After(600 * time.Millisecond):
				return errors.New("expected execCtx to cancel at LeaseExpiresAt when renew hangs")
			}
		})
		var sdkErr *SDKError
		if !errors.As(err, &sdkErr) || sdkErr.Code != CodeFulfillmentLeaseLost {
			t.Fatalf("expected CodeFulfillmentLeaseLost, got %v", err)
		}
		if !errors.Is(postExpiryWriteErr, ErrFulfillmentLeaseLost) {
			t.Fatalf("expected ErrFulfillmentLeaseLost on write after expiry, got %v", postExpiryWriteErr)
		}
		if strings.Contains(recorder.Body.String(), "after-expiry") || strings.Contains(recorder.Body.String(), DefaultSSETerminator) {
			t.Fatalf("must not write after lease expiry: %q", recorder.Body.String())
		}
		if len(fakeClient.completeDigestIn) != 0 {
			t.Fatalf("must not complete digest after lease expiry")
		}
	})

	t.Run("RenewKeepsReturningRetryableUnavailableUntilExpiry", func(t *testing.T) {
		var renewAttempts atomic.Int32
		fakeClient := &fakeDigestFulfillmentClient{
			startFn: func(_ context.Context, input StartFulfillmentInput) (FulfillmentStartResult, error) {
				return FulfillmentStartResult{
					PaymentOrderID:    input.PaymentOrderID,
					PaymentIdentifier: "pay_1",
					InvocationID:      input.PaymentOrderID,
					Status:            "RUNNING",
					AttemptCount:      1,
					RequestHash:       input.RequestHash,
					LeaseToken:        "ful_503",
					LeaseExpiresAt:    time.Now().Add(75 * time.Millisecond),
					LeaseVersion:      1,
				}, nil
			},
			renewFn: func(context.Context, RenewFulfillmentLeaseInput) (RenewedFulfillmentLease, error) {
				renewAttempts.Add(1)
				return RenewedFulfillmentLease{}, &SDKError{Code: CodeAgentPayUnavailable, Retryable: true}
			},
		}
		orch := DigestFulfillmentOrchestrator{
			Fulfillment:     fakeClient,
			Results:         NewMemoryFulfillmentResultStore(),
			FulfillmentMode: FulfillmentModeDigest,
			RenewInterval:   15 * time.Millisecond,
		}
		recorder := newDeadlineRecorder()
		req := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		var postExpiryWriteErr error
		_, err := orch.FulfillSSE(context.Background(), recorder, req, payment, func(execCtx context.Context, _ DigestFulfillmentInvocation, _ *http.Request, stream *DigestStreamWriter) error {
			if _, wErr := stream.Write([]byte("data: ok-while-valid\n\n")); wErr != nil {
				return wErr
			}
			select {
			case <-execCtx.Done():
				_, postExpiryWriteErr = stream.Write([]byte("data: forbidden-after-expiry\n\n"))
				return execCtx.Err()
			case <-time.After(600 * time.Millisecond):
				return errors.New("expected execCtx to cancel at LeaseExpiresAt when renew keeps returning 503")
			}
		})
		var sdkErr *SDKError
		if !errors.As(err, &sdkErr) || sdkErr.Code != CodeFulfillmentLeaseLost {
			t.Fatalf("expected CodeFulfillmentLeaseLost, got %v", err)
		}
		if renewAttempts.Load() < 1 {
			t.Fatalf("expected retryable renew attempts before expiry, got %d", renewAttempts.Load())
		}
		if !errors.Is(postExpiryWriteErr, ErrFulfillmentLeaseLost) {
			t.Fatalf("expected ErrFulfillmentLeaseLost after expiry, got %v", postExpiryWriteErr)
		}
		if strings.Contains(recorder.Body.String(), "forbidden-after-expiry") || strings.Contains(recorder.Body.String(), DefaultSSETerminator) {
			t.Fatalf("must not write after lease expiry: %q", recorder.Body.String())
		}
	})

	t.Run("SuccessfulRenewExtendsConfirmedDeadline", func(t *testing.T) {
		var renewCount atomic.Int32
		fakeClient := &fakeDigestFulfillmentClient{
			startFn: func(_ context.Context, input StartFulfillmentInput) (FulfillmentStartResult, error) {
				return FulfillmentStartResult{
					PaymentOrderID:    input.PaymentOrderID,
					PaymentIdentifier: "pay_1",
					InvocationID:      input.PaymentOrderID,
					Status:            "RUNNING",
					AttemptCount:      1,
					RequestHash:       input.RequestHash,
					LeaseToken:        "ful_ext",
					LeaseExpiresAt:    time.Now().Add(55 * time.Millisecond),
					LeaseVersion:      1,
				}, nil
			},
			renewFn: func(_ context.Context, input RenewFulfillmentLeaseInput) (RenewedFulfillmentLease, error) {
				renewCount.Add(1)
				return RenewedFulfillmentLease{
					PaymentOrderID: input.PaymentOrderID,
					Status:         "RUNNING",
					AttemptCount:   1,
					LeaseToken:     input.LeaseToken,
					LeaseExpiresAt: time.Now().Add(120 * time.Millisecond),
					LeaseVersion:   input.LeaseVersion + 1,
				}, nil
			},
		}
		orch := DigestFulfillmentOrchestrator{
			Fulfillment:     fakeClient,
			Results:         NewMemoryFulfillmentResultStore(),
			FulfillmentMode: FulfillmentModeDigest,
			RenewInterval:   18 * time.Millisecond,
		}
		recorder := newDeadlineRecorder()
		req := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		outcome, err := orch.FulfillSSE(context.Background(), recorder, req, payment, func(_ context.Context, _ DigestFulfillmentInvocation, _ *http.Request, stream *DigestStreamWriter) error {
			if _, wErr := stream.Write([]byte("data: step1\n\n")); wErr != nil {
				return wErr
			}
			time.Sleep(85 * time.Millisecond)
			_, wErr := stream.Write([]byte("data: step2\n\n"))
			return wErr
		})
		if err != nil || outcome.FulfillmentStatus != "SUCCEEDED" {
			t.Fatalf("expected renewed SSE stream to succeed: outcome=%+v err=%v", outcome, err)
		}
		if renewCount.Load() < 2 {
			t.Fatalf("expected multiple renewals, got %d", renewCount.Load())
		}
		want := "data: step1\n\ndata: step2\n\n" + DefaultSSETerminator
		if recorder.Body.String() != want {
			t.Fatalf("unexpected body: %q", recorder.Body.String())
		}
	})

	t.Run("Transient503OnFirstRenewRetriesBeforeExpiryWithoutCustomInterval", func(t *testing.T) {
		var renewCount atomic.Int32
		fakeClient := &fakeDigestFulfillmentClient{
			startFn: func(_ context.Context, input StartFulfillmentInput) (FulfillmentStartResult, error) {
				return FulfillmentStartResult{
					PaymentOrderID:    input.PaymentOrderID,
					PaymentIdentifier: "pay_1",
					InvocationID:      input.PaymentOrderID,
					Status:            "RUNNING",
					AttemptCount:      1,
					RequestHash:       input.RequestHash,
					LeaseToken:        "ful_transient",
					LeaseExpiresAt:    time.Now().Add(180 * time.Millisecond),
					LeaseVersion:      1,
				}, nil
			},
			renewFn: func(_ context.Context, input RenewFulfillmentLeaseInput) (RenewedFulfillmentLease, error) {
				n := renewCount.Add(1)
				if n == 1 {
					return RenewedFulfillmentLease{}, &SDKError{Code: CodeAgentPayUnavailable, Retryable: true}
				}
				return RenewedFulfillmentLease{
					PaymentOrderID: input.PaymentOrderID,
					Status:         "RUNNING",
					AttemptCount:   1,
					LeaseToken:     input.LeaseToken,
					LeaseExpiresAt: time.Now().Add(300 * time.Millisecond),
					LeaseVersion:   input.LeaseVersion + 1,
				}, nil
			},
		}
		orch := DigestFulfillmentOrchestrator{
			Fulfillment:     fakeClient,
			Results:         NewMemoryFulfillmentResultStore(),
			FulfillmentMode: FulfillmentModeDigest,
		}
		recorder := newDeadlineRecorder()
		req := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		outcome, err := orch.FulfillSSE(context.Background(), recorder, req, payment, func(_ context.Context, _ DigestFulfillmentInvocation, _ *http.Request, stream *DigestStreamWriter) error {
			if _, wErr := stream.Write([]byte("data: a\n\n")); wErr != nil {
				return wErr
			}
			time.Sleep(210 * time.Millisecond)
			_, wErr := stream.Write([]byte("data: b\n\n"))
			return wErr
		})
		if err != nil || outcome.FulfillmentStatus != "SUCCEEDED" {
			t.Fatalf("expected transient 503 renew to recover before expiry: outcome=%+v err=%v", outcome, err)
		}
		if renewCount.Load() < 2 {
			t.Fatalf("expected at least 2 renew attempts, got %d", renewCount.Load())
		}
	})
}

// 覆盖 P1 #4：客户端断流（写入失败 + 请求 context 取消）时完成单次业务保存与摘要提交，后续同订单重试直接回放且不二次执行业务。
func TestDigestFulfillmentClientDisconnectSingleExecutionAndReplay(t *testing.T) {
	reqHash := strings.Repeat("a", 64)

	t.Run("SSEClientDisconnectPersistsReplayAndExecutesOnce", func(t *testing.T) {
		idemSrv := newStatefulFulfillmentIdemServer(time.Now, 2*time.Minute, 30*time.Minute)
		idemSrv.seedOrder("ord_sse_disc", reqHash, FulfillmentModeDigest)
		ts := httptest.NewServer(idemSrv)
		defer ts.Close()

		client, err := NewHTTPPaymentOrderClient(ts.URL, "ak_disc", ts.Client())
		if err != nil {
			t.Fatal(err)
		}
		store := NewMemoryFulfillmentResultStore()
		orch := DigestFulfillmentOrchestrator{
			Fulfillment:     client,
			Results:         store,
			FulfillmentMode: FulfillmentModeDigest,
		}
		payment := confirmedPaymentForDigestTest()
		payment.Order.PaymentOrderID = "ord_sse_disc"
		payment.Settlement.PaymentOrderID = "ord_sse_disc"

		clientCtx, cancelClient := context.WithCancel(context.Background())
		discWriter := &disconnectAfterFirstWriteRecorder{
			header:       make(http.Header),
			onDisconnect: cancelClient,
		}
		req1 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", strings.NewReader(`{"stream":true}`)).WithContext(clientCtx)

		execCount := 0
		outcome1, err := orch.FulfillSSE(clientCtx, discWriter, req1, payment, func(execCtx context.Context, _ DigestFulfillmentInvocation, execReq *http.Request, stream *DigestStreamWriter) error {
			execCount++
			if _, wErr := stream.Write([]byte("data: chunk-1\n\n")); wErr != nil {
				return wErr
			}
			// 第二次写入触发底层 broken pipe 与 clientCtx 取消；stream.Write 应吸收客户端断连错误并保持 execCtx 有效。
			if _, wErr := stream.Write([]byte("data: chunk-2\n\n")); wErr != nil {
				return wErr
			}
			if execCtx.Err() != nil || execReq.Context().Err() != nil {
				return errors.New("execution context must not be canceled by client disconnect")
			}
			return nil
		})
		if err != nil {
			t.Fatalf("FulfillSSE should persist replay and complete digest despite client disconnect, got %v", err)
		}
		if outcome1.FulfillmentStatus != "SUCCEEDED" || !errors.Is(outcome1.DeliveryError, io.ErrClosedPipe) {
			t.Fatalf("unexpected outcome1: %+v", outcome1)
		}
		if strings.Contains(discWriter.buf.String(), "chunk-2") || strings.Contains(discWriter.buf.String(), DefaultSSETerminator) {
			t.Fatalf("disconnected writer should only have chunk-1, got %q", discWriter.buf.String())
		}

		// 客户端重连同订单重试：必须完整回放 chunk-1 + chunk-2 + [DONE]，且业务仅执行过 1 次。
		rec2 := newDeadlineRecorder()
		req2 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", strings.NewReader(`{"stream":true}`))
		outcome2, err := orch.FulfillSSE(context.Background(), rec2, req2, payment, func(_ context.Context, _ DigestFulfillmentInvocation, _ *http.Request, _ *DigestStreamWriter) error {
			execCount++
			return errors.New("executor must not run again after client disconnect")
		})
		if err != nil || !outcome2.Reused || execCount != 1 {
			t.Fatalf("outcome2=%+v err=%v execCount=%d", outcome2, err, execCount)
		}
		wantReplay := "data: chunk-1\n\ndata: chunk-2\n\n" + DefaultSSETerminator
		if rec2.Body.String() != wantReplay || rec2.Header().Get(PaymentResponseHeader) != payment.Settlement.PaymentResponse {
			t.Fatalf("unexpected replay body=%q payment-response=%q", rec2.Body.String(), rec2.Header().Get(PaymentResponseHeader))
		}
	})

	t.Run("JSONClientDisconnectMidExecutionPersistsReplayAndExecutesOnce", func(t *testing.T) {
		idemSrv := newStatefulFulfillmentIdemServer(time.Now, 2*time.Minute, 30*time.Minute)
		idemSrv.seedOrder("ord_json_disc", reqHash, FulfillmentModeDigest)
		ts := httptest.NewServer(idemSrv)
		defer ts.Close()

		client, err := NewHTTPPaymentOrderClient(ts.URL, "ak_disc", ts.Client())
		if err != nil {
			t.Fatal(err)
		}
		store := NewMemoryFulfillmentResultStore()
		orch := DigestFulfillmentOrchestrator{
			Fulfillment:     client,
			Results:         store,
			FulfillmentMode: FulfillmentModeDigest,
		}
		payment := confirmedPaymentForDigestTest()
		payment.Order.PaymentOrderID = "ord_json_disc"
		payment.Settlement.PaymentOrderID = "ord_json_disc"

		clientCtx, cancelClient := context.WithCancel(context.Background())
		req1 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", strings.NewReader(`{"stream":false}`)).WithContext(clientCtx)
		execCount := 0
		outcome1, err := orch.FulfillJSON(clientCtx, req1, payment, func(execCtx context.Context, _ DigestFulfillmentInvocation, execReq *http.Request) (FulfillmentResult, error) {
			execCount++
			cancelClient()
			if execCtx.Err() != nil || execReq.Context().Err() != nil {
				return FulfillmentResult{}, errors.New("execCtx must survive client disconnect")
			}
			return FulfillmentResult{StatusCode: http.StatusOK, Body: []byte(`{"result":"done"}`)}, nil
		})
		if err != nil || outcome1.FulfillmentStatus != "SUCCEEDED" {
			t.Fatalf("outcome1=%+v err=%v", outcome1, err)
		}

		req2 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", strings.NewReader(`{"stream":false}`))
		outcome2, err := orch.FulfillJSON(context.Background(), req2, payment, func(context.Context, DigestFulfillmentInvocation, *http.Request) (FulfillmentResult, error) {
			execCount++
			return FulfillmentResult{}, nil
		})
		if err != nil || !outcome2.Reused || string(outcome2.Result.Body) != `{"result":"done"}` || execCount != 1 {
			t.Fatalf("outcome2=%+v err=%v execCount=%d", outcome2, err, execCount)
		}
	})
}

func TestDigestFulfillmentPendingAndModeMismatchGuards(t *testing.T) {
	orch := DigestFulfillmentOrchestrator{
		Fulfillment:     &fakeDigestFulfillmentClient{},
		Results:         NewMemoryFulfillmentResultStore(),
		FulfillmentMode: FulfillmentModeDigest,
	}
	payment := confirmedPaymentForDigestTest()
	req := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)

	pending := payment
	pending.State = SettlementPending
	pending.Settlement.State = SettlementPending
	execCount := 0
	out, err := orch.FulfillJSON(context.Background(), req, pending, func(context.Context, DigestFulfillmentInvocation, *http.Request) (FulfillmentResult, error) {
		execCount++
		return FulfillmentResult{}, nil
	})
	if err != nil || !out.FulfillmentPending || execCount != 0 {
		t.Fatalf("pending payment must not run executor: out=%+v err=%v exec=%d", out, err, execCount)
	}

	mismatch := orch
	mismatch.FulfillmentMode = FulfillmentModeBody
	if _, err := mismatch.FulfillJSON(context.Background(), req, payment, func(context.Context, DigestFulfillmentInvocation, *http.Request) (FulfillmentResult, error) {
		execCount++
		return FulfillmentResult{}, nil
	}); err == nil {
		t.Fatalf("expected mode mismatch error")
	} else {
		var sdkErr *SDKError
		if !errors.As(err, &sdkErr) || sdkErr.Code != CodeFulfillmentModeMismatch {
			t.Fatalf("expected CodeFulfillmentModeMismatch, got %v", err)
		}
	}
}

type failingSaveStore struct {
	err error
}

func (f failingSaveStore) Load(context.Context, string) (FulfillmentResult, error) {
	return FulfillmentResult{}, ErrFulfillmentResultNotFound
}

func (f failingSaveStore) Save(context.Context, string, FulfillmentResult) error {
	return f.err
}

type disconnectAfterFirstWriteRecorder struct {
	header       http.Header
	statusCode   int
	writes       int
	buf          bytes.Buffer
	onDisconnect func()
}

func (d *disconnectAfterFirstWriteRecorder) Header() http.Header { return d.header }
func (d *disconnectAfterFirstWriteRecorder) WriteHeader(code int) {
	if d.statusCode == 0 {
		d.statusCode = code
	}
}
func (d *disconnectAfterFirstWriteRecorder) Write(p []byte) (int, error) {
	d.writes++
	if d.writes == 1 {
		return d.buf.Write(p)
	}
	if d.onDisconnect != nil {
		d.onDisconnect()
	}
	return 0, io.ErrClosedPipe
}
func (d *disconnectAfterFirstWriteRecorder) Flush()                           {}
func (d *disconnectAfterFirstWriteRecorder) SetWriteDeadline(time.Time) error { return nil }

// 覆盖复审 P1 #1：慢客户端停止读取阻塞底层 Write / Flush 时，按 StreamWriteTimeout 或租约到期解除阻塞，不卡死履约或绕过租约期限。
func TestDigestFulfillmentSlowClientDoesNotStallSSEOrBypassLeaseExpiry(t *testing.T) {
	reqHash := strings.Repeat("a", 64)

	t.Run("SlowClientBlocksWriteWhileLeaseValidDetachesPersistsAndReplaysOnce", func(t *testing.T) {
		idemSrv := newStatefulFulfillmentIdemServer(time.Now, 2*time.Minute, 30*time.Minute)
		idemSrv.seedOrder("ord_slow_1", reqHash, FulfillmentModeDigest)
		ts := httptest.NewServer(idemSrv)
		defer ts.Close()

		client, err := NewHTTPPaymentOrderClient(ts.URL, "ak_slow", ts.Client())
		if err != nil {
			t.Fatal(err)
		}
		store := NewMemoryFulfillmentResultStore()
		orch := DigestFulfillmentOrchestrator{
			Fulfillment:        client,
			Results:            store,
			FulfillmentMode:    FulfillmentModeDigest,
			StreamWriteTimeout: 35 * time.Millisecond,
		}
		payment := confirmedPaymentForDigestTest()
		payment.Order.PaymentOrderID = "ord_slow_1"
		payment.Settlement.PaymentOrderID = "ord_slow_1"

		unblockSlow := make(chan struct{})
		defer close(unblockSlow)
		slowWriter := &stallingResponseWriter{
			header:       make(http.Header),
			stallOnWrite: 2,
			unblock:      unblockSlow,
		}

		execCount := 0
		startedAt := time.Now()
		req1 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		outcome1, err := orch.FulfillSSE(context.Background(), slowWriter, req1, payment, func(_ context.Context, _ DigestFulfillmentInvocation, _ *http.Request, stream *DigestStreamWriter) error {
			execCount++
			if _, wErr := stream.Write([]byte("data: fast-1\n\n")); wErr != nil {
				return wErr
			}
			// 第二包遇到慢客户端阻塞；应在 StreamWriteTimeout (~35ms) 解除阻塞并继续缓冲后续分片。
			if _, wErr := stream.Write([]byte("data: slow-2\n\n")); wErr != nil {
				return wErr
			}
			if _, wErr := stream.Write([]byte("data: tail-3\n\n")); wErr != nil {
				return wErr
			}
			return nil
		})
		if err != nil {
			t.Fatalf("FulfillSSE should succeed despite slow client, got %v", err)
		}
		if elapsed := time.Since(startedAt); elapsed > 600*time.Millisecond {
			t.Fatalf("slow client stalled FulfillSSE for %v", elapsed)
		}
		if outcome1.FulfillmentStatus != "SUCCEEDED" || !errors.Is(outcome1.DeliveryError, os.ErrDeadlineExceeded) {
			t.Fatalf("unexpected outcome1: %+v", outcome1)
		}
		slowWriter.handlerReturned.Store(true)
		if slowWriter.postReturnOps.Load() != 0 {
			t.Fatalf("writer touched after FulfillSSE returned: %d", slowWriter.postReturnOps.Load())
		}

		// 同订单重试必须直接回放完整流（含 slow-2、tail-3 与 [DONE]），且业务仅执行 1 次。
		rec2 := newDeadlineRecorder()
		req2 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		outcome2, err := orch.FulfillSSE(context.Background(), rec2, req2, payment, func(_ context.Context, _ DigestFulfillmentInvocation, _ *http.Request, _ *DigestStreamWriter) error {
			execCount++
			return errors.New("must not re-execute after slow client")
		})
		if err != nil || !outcome2.Reused || execCount != 1 {
			t.Fatalf("outcome2=%+v err=%v exec=%d", outcome2, err, execCount)
		}
		want := "data: fast-1\n\ndata: slow-2\n\ndata: tail-3\n\n" + DefaultSSETerminator
		if rec2.Body.String() != want {
			t.Fatalf("unexpected replay body=%q", rec2.Body.String())
		}
	})

	t.Run("SlowClientBlockedInWriteOrFlushUnblocksAtLeaseExpiry", func(t *testing.T) {
		for _, stallFlush := range []bool{false, true} {
			name := "StallInWrite"
			if stallFlush {
				name = "StallInFlush"
			}
			t.Run(name, func(t *testing.T) {
				fakeClient := &fakeDigestFulfillmentClient{
					startFn: func(_ context.Context, input StartFulfillmentInput) (FulfillmentStartResult, error) {
						return FulfillmentStartResult{
							PaymentOrderID:    input.PaymentOrderID,
							PaymentIdentifier: "pay_1",
							InvocationID:      input.PaymentOrderID,
							Status:            "RUNNING",
							AttemptCount:      1,
							RequestHash:       input.RequestHash,
							LeaseToken:        "ful_slow_exp",
							LeaseExpiresAt:    time.Now().Add(65 * time.Millisecond),
							LeaseVersion:      1,
						}, nil
					},
					renewFn: func(context.Context, RenewFulfillmentLeaseInput) (RenewedFulfillmentLease, error) {
						return RenewedFulfillmentLease{}, &SDKError{Code: CodeAgentPayUnavailable, Retryable: true}
					},
				}
				orch := DigestFulfillmentOrchestrator{
					Fulfillment:        fakeClient,
					Results:            NewMemoryFulfillmentResultStore(),
					FulfillmentMode:    FulfillmentModeDigest,
					StreamWriteTimeout: 5 * time.Second, // 大于租约有效期，验证租约到期仍能强制打断阻塞写/Flush
					RenewInterval:      20 * time.Millisecond,
				}
				unblockSlow := make(chan struct{})
				defer close(unblockSlow)
				slowWriter := &stallingResponseWriter{
					header:       make(http.Header),
					stallOnWrite: 1,
					stallOnFlush: stallFlush,
					unblock:      unblockSlow,
				}
				if stallFlush {
					slowWriter.stallOnWrite = 0
				}

				payment := confirmedPaymentForDigestTest()
				req := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
				startedAt := time.Now()
				_, err := orch.FulfillSSE(context.Background(), slowWriter, req, payment, func(_ context.Context, _ DigestFulfillmentInvocation, _ *http.Request, stream *DigestStreamWriter) error {
					if stallFlush {
						if _, wErr := stream.Write([]byte("data: first\n\n")); wErr != nil {
							return wErr
						}
						slowWriter.armFlushStall.Store(true)
						stream.Flush()
						_, wErr := stream.Write([]byte("data: second\n\n"))
						return wErr
					}
					_, wErr := stream.Write([]byte("data: blocked\n\n"))
					return wErr
				})
				var sdkErr *SDKError
				if !errors.As(err, &sdkErr) || sdkErr.Code != CodeFulfillmentLeaseLost {
					t.Fatalf("expected CodeFulfillmentLeaseLost when lease expires during stalled write/flush, got %v", err)
				}
				if elapsed := time.Since(startedAt); elapsed > 600*time.Millisecond {
					t.Fatalf("expected lease expiry to unblock within ~65ms, took %v", elapsed)
				}
				if len(fakeClient.completeDigestIn) != 0 {
					t.Fatalf("must not complete digest after lease expiry")
				}
				slowWriter.handlerReturned.Store(true)
				if slowWriter.postReturnOps.Load() != 0 {
					t.Fatalf("writer touched after FulfillSSE returned: %d", slowWriter.postReturnOps.Load())
				}
			})
		}
	})

	t.Run("RealTCPHttpServerSlowClientSetWriteDeadline", func(t *testing.T) {
		idemSrv := newStatefulFulfillmentIdemServer(time.Now, 2*time.Minute, 30*time.Minute)
		idemSrv.seedOrder("ord_tcp_slow", reqHash, FulfillmentModeDigest)
		agentPayTS := httptest.NewServer(idemSrv)
		defer agentPayTS.Close()

		client, err := NewHTTPPaymentOrderClient(agentPayTS.URL, "ak_tcp", agentPayTS.Client())
		if err != nil {
			t.Fatal(err)
		}
		store := NewMemoryFulfillmentResultStore()
		orch := DigestFulfillmentOrchestrator{
			Fulfillment:        client,
			Results:            store,
			FulfillmentMode:    FulfillmentModeDigest,
			StreamWriteTimeout: 40 * time.Millisecond,
		}
		payment := confirmedPaymentForDigestTest()
		payment.Order.PaymentOrderID = "ord_tcp_slow"
		payment.Settlement.PaymentOrderID = "ord_tcp_slow"

		var execCount atomic.Int32
		handlerDone := make(chan FulfillmentOutcome, 1)
		handlerErr := make(chan error, 1)
		chunkPayload := "data: " + strings.Repeat("x", 64*1024) + "\n\n"
		// 写入总量需接近 maxFulfillmentResultBytes（8MB）：127 × 64KB ≈ 7.9MB，且未超限。
		// 若只写约 2MB，Linux CI 上 TCP 发送缓冲（tcp_wmem 上限约 4MB）可完整吸收，
		// 写操作永远不会超时，DeliveryError 为 nil，测试失败；macOS 本地缓冲较小所以能通过。

		providerTS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			out, hErr := orch.FulfillSSE(r.Context(), w, r, payment, func(_ context.Context, _ DigestFulfillmentInvocation, _ *http.Request, stream *DigestStreamWriter) error {
				execCount.Add(1)
				for range 127 {
					if _, wErr := stream.Write([]byte(chunkPayload)); wErr != nil {
						return wErr
					}
				}
				return nil
			})
			if hErr != nil {
				handlerErr <- hErr
				return
			}
			handlerDone <- out
		}))
		defer providerTS.Close()

		// 建立真实 TCP 连接并调小接收缓冲，发送请求后完全不读取，制造真实内核缓冲区写满阻塞。
		rawConn, err := net.Dial("tcp", providerTS.Listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer rawConn.Close()
		if tcpConn, ok := rawConn.(*net.TCPConn); ok {
			_ = tcpConn.SetReadBuffer(4096)
		}
		_, err = io.WriteString(rawConn, "POST /v1/chat HTTP/1.1\r\nHost: provider.local\r\nContent-Length: 0\r\n\r\n")
		if err != nil {
			t.Fatal(err)
		}

		select {
		case hErr := <-handlerErr:
			t.Fatalf("FulfillSSE failed on TCP slow client: %v", hErr)
		case out := <-handlerDone:
			if out.FulfillmentStatus != "SUCCEEDED" || out.DeliveryError == nil {
				t.Fatalf("expected SUCCEEDED with DeliveryError on slow TCP client, got %+v", out)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("TCP slow client stalled HTTP handler despite ResponseController.SetWriteDeadline")
		}

		// 正常客户端重连同订单：验证只执行过 1 次业务且能完整回放。
		rec := newDeadlineRecorder()
		req := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		reused, err := orch.FulfillSSE(context.Background(), rec, req, payment, func(_ context.Context, _ DigestFulfillmentInvocation, _ *http.Request, _ *DigestStreamWriter) error {
			execCount.Add(1)
			return nil
		})
		if err != nil || !reused.Reused || execCount.Load() != 1 {
			t.Fatalf("reused=%+v err=%v exec=%d", reused, err, execCount.Load())
		}
	})
}

// 覆盖复审 P1 #2：租约交接期间旧实例慢 Save 晚于新实例落盘，即使底层是盲覆盖（Last-Write-Wins）存储，也绝不能覆盖新实例已提交摘要对应的回放。
func TestDigestFulfillmentStaleLeaseLateSaveCannotCorruptNewLeaseReplay(t *testing.T) {
	reqHash := strings.Repeat("a", 64)

	t.Run("JSONBlindOverwriteStoreStaleSaveFinishesAfterNewLeaseCommits", func(t *testing.T) {
		var clockMu sync.Mutex
		now := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
		clockFn := func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		}
		advance := func(d time.Duration) {
			clockMu.Lock()
			now = now.Add(d)
			clockMu.Unlock()
		}

		idemSrv := newStatefulFulfillmentIdemServer(clockFn, 2*time.Minute, 30*time.Minute)
		idemSrv.seedOrder("ord_race_json", reqHash, FulfillmentModeDigest)
		ts := httptest.NewServer(idemSrv)
		defer ts.Close()

		client, err := NewHTTPPaymentOrderClient(ts.URL, "ak_race", ts.Client())
		if err != nil {
			t.Fatal(err)
		}

		staleSaveEntered := make(chan struct{})
		releaseStaleSave := make(chan struct{})
		var trapOnce sync.Once
		store := &blindOverwriteResultStore{
			results: make(map[string]FulfillmentResult),
			beforeSave: func(_ string, res FulfillmentResult) {
				if bytes.Contains(res.Body, []byte("stale-A")) {
					trapOnce.Do(func() {
						close(staleSaveEntered)
						<-releaseStaleSave
					})
				}
			},
		}

		orch := DigestFulfillmentOrchestrator{
			Fulfillment:     client,
			Results:         store,
			FulfillmentMode: FulfillmentModeDigest,
			Clock:           clockFn,
		}
		payment := confirmedPaymentForDigestTest()
		payment.Order.PaymentOrderID = "ord_race_json"
		payment.Settlement.PaymentOrderID = "ord_race_json"

		// 实例 1（AttemptCount=1）生成 stale-A，进入 Save 时卡住，期间租约过期。
		var inst1Err error
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			req1 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
			_, inst1Err = orch.FulfillJSON(context.Background(), req1, payment, func(context.Context, DigestFulfillmentInvocation, *http.Request) (FulfillmentResult, error) {
				return FulfillmentResult{StatusCode: http.StatusOK, Body: []byte(`{"gen":"stale-A"}`)}, nil
			})
		}()

		<-staleSaveEntered
		// 推进时钟使租约 1 过期；实例 2（AttemptCount=2）抢到新租约，未命中缓存，生成 fresh-B 并成功提交摘要到服务端。
		advance(3 * time.Minute)
		req2 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		out2, err := orch.FulfillJSON(context.Background(), req2, payment, func(context.Context, DigestFulfillmentInvocation, *http.Request) (FulfillmentResult, error) {
			return FulfillmentResult{StatusCode: http.StatusOK, Body: []byte(`{"gen":"fresh-B"}`)}, nil
		})
		if err != nil || out2.FulfillmentStatus != "SUCCEEDED" || string(out2.Result.Body) != `{"gen":"fresh-B"}` {
			t.Fatalf("instance 2 should succeed with fresh-B: out2=%+v err=%v", out2, err)
		}

		// 放行旧实例 1 的慢 Save：它在实例 2 已经提交 fresh-B 之后落盘。
		close(releaseStaleSave)
		wg.Wait()
		var sdkErr *SDKError
		if !errors.As(inst1Err, &sdkErr) || sdkErr.Code != CodeFulfillmentLeaseLost {
			t.Fatalf("stale instance 1 should return CodeFulfillmentLeaseLost, got %v", inst1Err)
		}

		// 实例 3 重放已完成订单：必须精确读回 fresh-B，绝不能因旧实例晚写入而出现哈希不匹配或读到 stale-A。
		req3 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		out3, err := orch.FulfillJSON(context.Background(), req3, payment, func(context.Context, DigestFulfillmentInvocation, *http.Request) (FulfillmentResult, error) {
			t.Fatal("must not execute on Reused order")
			return FulfillmentResult{}, nil
		})
		if err != nil || !out3.Reused || string(out3.Result.Body) != `{"gen":"fresh-B"}` {
			t.Fatalf("replay corrupted by stale save: out3=%+v err=%v", out3, err)
		}
	})

	t.Run("SSEConflictAndOverwriteIsolationAcrossLeaseHandover", func(t *testing.T) {
		var clockMu sync.Mutex
		now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
		clockFn := func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		}
		advance := func(d time.Duration) {
			clockMu.Lock()
			now = now.Add(d)
			clockMu.Unlock()
		}

		idemSrv := newStatefulFulfillmentIdemServer(clockFn, 2*time.Minute, 30*time.Minute)
		idemSrv.seedOrder("ord_race_sse", reqHash, FulfillmentModeDigest)
		ts := httptest.NewServer(idemSrv)
		defer ts.Close()

		client, err := NewHTTPPaymentOrderClient(ts.URL, "ak_race_sse", ts.Client())
		if err != nil {
			t.Fatal(err)
		}

		staleSaveEntered := make(chan struct{})
		releaseStaleSave := make(chan struct{})
		var trapOnce sync.Once
		// 同时覆盖严格拒绝同 key 冲突的存储与晚写入交错场景。
		baseMem := NewMemoryFulfillmentResultStore()
		store := &hookedResultStore{
			inner: baseMem,
			beforeSave: func(_ string, res FulfillmentResult) {
				if bytes.Contains(res.Body, []byte("stale-sse")) {
					trapOnce.Do(func() {
						close(staleSaveEntered)
						<-releaseStaleSave
					})
				}
			},
		}

		orch := DigestFulfillmentOrchestrator{
			Fulfillment:     client,
			Results:         store,
			FulfillmentMode: FulfillmentModeDigest,
			Clock:           clockFn,
		}
		payment := confirmedPaymentForDigestTest()
		payment.Order.PaymentOrderID = "ord_race_sse"
		payment.Settlement.PaymentOrderID = "ord_race_sse"

		var inst1Err error
		var wg sync.WaitGroup
		wg.Add(1)
		rec1 := newDeadlineRecorder()
		go func() {
			defer wg.Done()
			req1 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
			_, inst1Err = orch.FulfillSSE(context.Background(), rec1, req1, payment, func(_ context.Context, _ DigestFulfillmentInvocation, _ *http.Request, stream *DigestStreamWriter) error {
				_, wErr := stream.Write([]byte("data: stale-sse\n\n"))
				return wErr
			})
		}()

		<-staleSaveEntered
		advance(3 * time.Minute)

		rec2 := newDeadlineRecorder()
		req2 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		out2, err := orch.FulfillSSE(context.Background(), rec2, req2, payment, func(_ context.Context, _ DigestFulfillmentInvocation, _ *http.Request, stream *DigestStreamWriter) error {
			_, wErr := stream.Write([]byte("data: fresh-sse\n\n"))
			return wErr
		})
		if err != nil || out2.FulfillmentStatus != "SUCCEEDED" {
			t.Fatalf("instance 2 SSE should succeed: out2=%+v err=%v", out2, err)
		}

		close(releaseStaleSave)
		wg.Wait()
		var sdkErr *SDKError
		if !errors.As(inst1Err, &sdkErr) || sdkErr.Code != CodeFulfillmentLeaseLost {
			t.Fatalf("stale SSE instance 1 should return CodeFulfillmentLeaseLost, got %v", inst1Err)
		}
		if strings.Contains(rec1.Body.String(), DefaultSSETerminator) {
			t.Fatalf("stale SSE instance 1 must not send terminator: %q", rec1.Body.String())
		}

		rec3 := newDeadlineRecorder()
		req3 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		out3, err := orch.FulfillSSE(context.Background(), rec3, req3, payment, func(_ context.Context, _ DigestFulfillmentInvocation, _ *http.Request, _ *DigestStreamWriter) error {
			t.Fatal("must not execute on Reused SSE order")
			return nil
		})
		wantSSE := "data: fresh-sse\n\n" + DefaultSSETerminator
		if err != nil || !out3.Reused || rec3.Body.String() != wantSSE {
			t.Fatalf("SSE replay corrupted: out3=%+v err=%v body=%q", out3, err, rec3.Body.String())
		}
	})
}

type deadlineResponseRecorder struct {
	*httptest.ResponseRecorder
	flushCount atomic.Int32
	flushErr   error
}

func newDeadlineRecorder() *deadlineResponseRecorder {
	return &deadlineResponseRecorder{ResponseRecorder: httptest.NewRecorder()}
}

func (d *deadlineResponseRecorder) SetWriteDeadline(time.Time) error {
	return nil
}

func (d *deadlineResponseRecorder) FlushError() error {
	d.flushCount.Add(1)
	d.ResponseRecorder.Flush()
	return d.flushErr
}

// unwrappingResponseWriter 模拟仅通过 Unwrap() 暴露底层连接能力的中间件包装器（自身不实现 http.Flusher 也不实现 SetWriteDeadline）。
type unwrappingResponseWriter struct {
	inner http.ResponseWriter
}

func (u *unwrappingResponseWriter) Header() http.Header         { return u.inner.Header() }
func (u *unwrappingResponseWriter) WriteHeader(code int)        { u.inner.WriteHeader(code) }
func (u *unwrappingResponseWriter) Write(p []byte) (int, error) { return u.inner.Write(p) }
func (u *unwrappingResponseWriter) Unwrap() http.ResponseWriter { return u.inner }

type deadlineWithoutFlushWriter struct {
	header http.Header
}

func (w *deadlineWithoutFlushWriter) Header() http.Header              { return w.header }
func (w *deadlineWithoutFlushWriter) WriteHeader(int)                  {}
func (w *deadlineWithoutFlushWriter) Write(p []byte) (int, error)      { return len(p), nil }
func (w *deadlineWithoutFlushWriter) SetWriteDeadline(time.Time) error { return nil }

type stallingResponseWriter struct {
	mu              sync.Mutex
	header          http.Header
	statusCode      int
	writes          int
	stallOnWrite    int
	stallOnFlush    bool
	armFlushStall   atomic.Bool
	unblock         <-chan struct{}
	deadline        time.Time
	stickyErr       error
	handlerReturned atomic.Bool
	postReturnOps   atomic.Int32
}

func (s *stallingResponseWriter) Header() http.Header { return s.header }
func (s *stallingResponseWriter) WriteHeader(code int) {
	if s.handlerReturned.Load() {
		s.postReturnOps.Add(1)
	}
	s.mu.Lock()
	if s.statusCode == 0 {
		s.statusCode = code
	}
	s.mu.Unlock()
}
func (s *stallingResponseWriter) SetWriteDeadline(d time.Time) error {
	if s.handlerReturned.Load() {
		s.postReturnOps.Add(1)
	}
	s.mu.Lock()
	s.deadline = d
	s.mu.Unlock()
	return nil
}
func (s *stallingResponseWriter) waitUntilDeadlineOrUnblock() error {
	s.mu.Lock()
	dl := s.deadline
	s.mu.Unlock()
	if !dl.IsZero() {
		wait := time.Until(dl)
		if wait <= 0 {
			return os.ErrDeadlineExceeded
		}
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-s.unblock:
			return io.ErrClosedPipe
		case <-timer.C:
			return os.ErrDeadlineExceeded
		}
	}
	<-s.unblock
	return io.ErrClosedPipe
}
func (s *stallingResponseWriter) Write(p []byte) (int, error) {
	if s.handlerReturned.Load() {
		s.postReturnOps.Add(1)
	}
	s.mu.Lock()
	if s.stickyErr != nil {
		err := s.stickyErr
		s.mu.Unlock()
		return 0, err
	}
	s.writes++
	n := s.writes
	s.mu.Unlock()
	if s.stallOnWrite > 0 && n >= s.stallOnWrite {
		err := s.waitUntilDeadlineOrUnblock()
		s.mu.Lock()
		s.stickyErr = err
		s.mu.Unlock()
		return 0, err
	}
	return len(p), nil
}
func (s *stallingResponseWriter) Flush() {
	if s.handlerReturned.Load() {
		s.postReturnOps.Add(1)
	}
	if s.stallOnFlush && s.armFlushStall.Load() {
		err := s.waitUntilDeadlineOrUnblock()
		s.mu.Lock()
		s.stickyErr = err
		s.mu.Unlock()
	}
}

type blindOverwriteResultStore struct {
	mu         sync.Mutex
	results    map[string]FulfillmentResult
	beforeSave func(string, FulfillmentResult)
	afterSave  func(string, FulfillmentResult)
}

func (s *blindOverwriteResultStore) Load(_ context.Context, key string) (FulfillmentResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	res, ok := s.results[key]
	if !ok {
		return FulfillmentResult{}, ErrFulfillmentResultNotFound
	}
	return cloneFulfillmentResult(res), nil
}

func (s *blindOverwriteResultStore) Save(_ context.Context, key string, res FulfillmentResult) error {
	if s.beforeSave != nil {
		s.beforeSave(key, res)
	}
	s.mu.Lock()
	s.results[key] = cloneFulfillmentResult(res)
	s.mu.Unlock()
	if s.afterSave != nil {
		s.afterSave(key, res)
	}
	return nil
}

type hookedResultStore struct {
	inner      FulfillmentResultStore
	beforeLoad func(string)
	loadErrFn  func(string) error
	beforeSave func(string, FulfillmentResult)
	saveErrFn  func(string, FulfillmentResult) error
	afterSave  func(string, FulfillmentResult)
}

func (h *hookedResultStore) Load(ctx context.Context, key string) (FulfillmentResult, error) {
	if h.beforeLoad != nil {
		h.beforeLoad(key)
	}
	if h.loadErrFn != nil {
		if err := h.loadErrFn(key); err != nil {
			return FulfillmentResult{}, err
		}
	}
	return h.inner.Load(ctx, key)
}

func (h *hookedResultStore) Save(ctx context.Context, key string, res FulfillmentResult) error {
	if h.beforeSave != nil {
		h.beforeSave(key, res)
	}
	if h.saveErrFn != nil {
		if err := h.saveErrFn(key, res); err != nil {
			return err
		}
	}
	err := h.inner.Save(ctx, key, res)
	if err == nil && h.afterSave != nil {
		h.afterSave(key, res)
	}
	return err
}

// 覆盖三审 P1 #1：对不支持 SetWriteDeadline 的 ResponseWriter 在开始流式履约前（含结算与申请租约前）立即拒绝，杜绝后台写协程越界访问 ResponseWriter。
func TestDigestFulfillmentSSERejectsWriterWithoutWriteDeadlineSupport(t *testing.T) {
	payment := confirmedPaymentForDigestTest()
	fakeClient := &fakeDigestFulfillmentClient{}
	orch := DigestFulfillmentOrchestrator{
		Fulfillment:     fakeClient,
		Results:         NewMemoryFulfillmentResultStore(),
		FulfillmentMode: FulfillmentModeDigest,
	}

	t.Run("FulfillSSERejectsUnsupportedWriterBeforeStart", func(t *testing.T) {
		unsupportedWriter := httptest.NewRecorder() // 标准 ResponseRecorder 不实现 SetWriteDeadline
		req := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		execCalled := false
		_, err := orch.FulfillSSE(context.Background(), unsupportedWriter, req, payment, func(context.Context, DigestFulfillmentInvocation, *http.Request, *DigestStreamWriter) error {
			execCalled = true
			return nil
		})
		var sdkErr *SDKError
		if !errors.As(err, &sdkErr) || sdkErr.Code != CodeFulfillmentStreamUnsupported || sdkErr.Retryable {
			t.Fatalf("expected non-retryable CodeFulfillmentStreamUnsupported, got %v", err)
		}
		if !errors.Is(err, ErrFulfillmentStreamUnsupported) {
			t.Fatalf("expected ErrFulfillmentStreamUnsupported cause, got %v", err)
		}
		if execCalled || len(fakeClient.startIn) != 0 {
			t.Fatalf("must reject before StartFulfillment or executor: exec=%v starts=%d", execCalled, len(fakeClient.startIn))
		}
	})

	t.Run("ExecuteSSERejectsUnsupportedWriterBeforePaymentSettle", func(t *testing.T) {
		unsupportedWriter := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		// Payments 未配置客户端：若 ExecuteSSE 未在 Settle 前拦截，此处会返回其他错误而非 CodeFulfillmentStreamUnsupported。
		_, err := orch.ExecuteSSE(context.Background(), unsupportedWriter, req, PaymentRetry{}, func(context.Context, DigestFulfillmentInvocation, *http.Request, *DigestStreamWriter) error {
			t.Fatal("executor must not run")
			return nil
		})
		var sdkErr *SDKError
		if !errors.As(err, &sdkErr) || sdkErr.Code != CodeFulfillmentStreamUnsupported {
			t.Fatalf("expected CodeFulfillmentStreamUnsupported before Settle, got %v", err)
		}
	})

	t.Run("RejectsWriterSupportingWriteDeadlineWithoutFlush", func(t *testing.T) {
		noFlushWriter := &deadlineWithoutFlushWriter{header: make(http.Header)}
		req := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		startsBefore := len(fakeClient.startIn)
		_, err := orch.FulfillSSE(context.Background(), noFlushWriter, req, payment, func(context.Context, DigestFulfillmentInvocation, *http.Request, *DigestStreamWriter) error {
			t.Fatal("executor must not run when writer lacks Flush")
			return nil
		})
		var sdkErr *SDKError
		if !errors.As(err, &sdkErr) || sdkErr.Code != CodeFulfillmentStreamUnsupported {
			t.Fatalf("expected CodeFulfillmentStreamUnsupported when writer lacks Flush, got %v", err)
		}
		if len(fakeClient.startIn) != startsBefore {
			t.Fatalf("must reject before StartFulfillment")
		}
	})

	t.Run("WrappedWriterOnlyImplementingUnwrapFlushesPaymentResponseAndEvents", func(t *testing.T) {
		inner := newDeadlineRecorder()
		wrapped := &unwrappingResponseWriter{inner: inner}
		// 确认外层包装器自身不实现 http.Flusher。
		if _, ok := http.ResponseWriter(wrapped).(http.Flusher); ok {
			t.Fatalf("unwrappingResponseWriter must not directly implement http.Flusher")
		}

		req := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		var flushedBeforeFirstEvent bool
		var paymentHeaderBeforeFirstEvent string
		var flushAfterFirstEvent int32
		out, err := orch.FulfillSSE(context.Background(), wrapped, req, payment, func(_ context.Context, _ DigestFulfillmentInvocation, _ *http.Request, stream *DigestStreamWriter) error {
			flushedBeforeFirstEvent = inner.Flushed && inner.flushCount.Load() >= 1
			paymentHeaderBeforeFirstEvent = inner.Header().Get(PaymentResponseHeader)
			if _, wErr := stream.Write([]byte("data: unwrapped\n\n")); wErr != nil {
				return wErr
			}
			flushAfterFirstEvent = inner.flushCount.Load()
			return nil
		})
		if err != nil || out.FulfillmentStatus != "SUCCEEDED" {
			t.Fatalf("expected Unwrap writer to succeed: out=%+v err=%v", out, err)
		}
		if !flushedBeforeFirstEvent || paymentHeaderBeforeFirstEvent == "" {
			t.Fatalf("expected PAYMENT-RESPONSE flushed via ResponseController.Flush before first event: flushed=%v hdr=%q",
				flushedBeforeFirstEvent, paymentHeaderBeforeFirstEvent)
		}
		if flushAfterFirstEvent < 2 {
			t.Fatalf("expected event write to flush via ResponseController.Flush, flushCount=%d", flushAfterFirstEvent)
		}
		if inner.Body.String() != "data: unwrapped\n\n"+DefaultSSETerminator {
			t.Fatalf("unexpected body=%q", inner.Body.String())
		}
	})

	t.Run("ResponseControllerFlushErrorCapturedWithoutAbortingDigestPersistence", func(t *testing.T) {
		inner := newDeadlineRecorder()
		inner.flushErr = io.ErrShortWrite
		wrapped := &unwrappingResponseWriter{inner: inner}

		localOrch := DigestFulfillmentOrchestrator{
			Fulfillment:     &fakeDigestFulfillmentClient{},
			Results:         NewMemoryFulfillmentResultStore(),
			FulfillmentMode: FulfillmentModeDigest,
		}
		req := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		out, err := localOrch.FulfillSSE(context.Background(), wrapped, req, payment, func(_ context.Context, _ DigestFulfillmentInvocation, _ *http.Request, stream *DigestStreamWriter) error {
			_, wErr := stream.Write([]byte("data: flush-err-chunk\n\n"))
			return wErr
		})
		if err != nil || out.FulfillmentStatus != "SUCCEEDED" {
			t.Fatalf("expected digest completion despite client flush error: out=%+v err=%v", out, err)
		}
		if !errors.Is(out.DeliveryError, io.ErrShortWrite) {
			t.Fatalf("expected DeliveryError to capture FlushError io.ErrShortWrite, got %v", out.DeliveryError)
		}
	})
}

// 覆盖三审 P1 #2：当第一笔 Save（或业务刚执行完）期间租约恰好到期，正文一旦已落盘，新租约必须直接恢复复用该正文，绝不能再次执行业务。
func TestDigestFulfillmentPersistedBodyAcrossLeaseExpirySingleExecution(t *testing.T) {
	reqHash := strings.Repeat("a", 64)

	t.Run("JSONFirstSavePersistsDuringLeaseExpiryNextLeaseRecoversOnce", func(t *testing.T) {
		var clockMu sync.Mutex
		now := time.Date(2026, 12, 1, 11, 0, 0, 0, time.UTC)
		clockFn := func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		}
		advance := func(d time.Duration) {
			clockMu.Lock()
			now = now.Add(d)
			clockMu.Unlock()
		}

		idemSrv := newStatefulFulfillmentIdemServer(clockFn, 2*time.Minute, 30*time.Minute)
		idemSrv.seedOrder("ord_once_json", reqHash, FulfillmentModeDigest)
		ts := httptest.NewServer(idemSrv)
		defer ts.Close()

		client, err := NewHTTPPaymentOrderClient(ts.URL, "ak_once_json", ts.Client())
		if err != nil {
			t.Fatal(err)
		}

		var saveCount atomic.Int32
		store := &hookedResultStore{
			inner: NewMemoryFulfillmentResultStore(),
			afterSave: func(_ string, _ FulfillmentResult) {
				// 第一笔写入已经成功落盘，此时租约恰好到期！
				if saveCount.Add(1) == 1 {
					advance(3 * time.Minute)
				}
			},
		}

		orch := DigestFulfillmentOrchestrator{
			Fulfillment:     client,
			Results:         store,
			FulfillmentMode: FulfillmentModeDigest,
			Clock:           clockFn,
		}
		payment := confirmedPaymentForDigestTest()
		payment.Order.PaymentOrderID = "ord_once_json"
		payment.Settlement.PaymentOrderID = "ord_once_json"

		execCount := 0
		req1 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		_, err1 := orch.FulfillJSON(context.Background(), req1, payment, func(context.Context, DigestFulfillmentInvocation, *http.Request) (FulfillmentResult, error) {
			execCount++
			return FulfillmentResult{StatusCode: http.StatusOK, Body: []byte(`{"answer":"only-once"}`)}, nil
		})
		var sdkErr *SDKError
		if !errors.As(err1, &sdkErr) || sdkErr.Code != CodeFulfillmentLeaseLost {
			t.Fatalf("expected attempt 1 to stop with CodeFulfillmentLeaseLost after first save, got %v", err1)
		}
		if saveCount.Load() != 1 {
			t.Fatalf("attempt 1 should have stopped right after first save, got saveCount=%d", saveCount.Load())
		}

		// 新租约（AttemptCount=2，RUNNING，无已提交摘要）必须命中 attempt/1 已持久化正文，绝不二次调用 executor。
		req2 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		out2, err2 := orch.FulfillJSON(context.Background(), req2, payment, func(context.Context, DigestFulfillmentInvocation, *http.Request) (FulfillmentResult, error) {
			execCount++
			t.Fatal("must not re-execute business when attempt 1 body already persisted")
			return FulfillmentResult{}, nil
		})
		if err2 != nil || out2.FulfillmentStatus != "SUCCEEDED" || execCount != 1 {
			t.Fatalf("out2=%+v err2=%v execCount=%d", out2, err2, execCount)
		}
		if string(out2.Result.Body) != `{"answer":"only-once"}` {
			t.Fatalf("unexpected recovered body=%q", string(out2.Result.Body))
		}

		// 第三次调用（Reused=true）按权威摘要回放同一结果。
		req3 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		out3, err3 := orch.FulfillJSON(context.Background(), req3, payment, func(context.Context, DigestFulfillmentInvocation, *http.Request) (FulfillmentResult, error) {
			t.Fatal("must not execute on Reused order")
			return FulfillmentResult{}, nil
		})
		if err3 != nil || !out3.Reused || string(out3.Result.Body) != `{"answer":"only-once"}` || execCount != 1 {
			t.Fatalf("out3=%+v err3=%v execCount=%d", out3, err3, execCount)
		}
	})

	t.Run("SSEFirstSavePersistsDuringLeaseExpiryNextLeaseRecoversOnce", func(t *testing.T) {
		var clockMu sync.Mutex
		now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
		clockFn := func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		}
		advance := func(d time.Duration) {
			clockMu.Lock()
			now = now.Add(d)
			clockMu.Unlock()
		}

		idemSrv := newStatefulFulfillmentIdemServer(clockFn, 2*time.Minute, 30*time.Minute)
		idemSrv.seedOrder("ord_once_sse", reqHash, FulfillmentModeDigest)
		ts := httptest.NewServer(idemSrv)
		defer ts.Close()

		client, err := NewHTTPPaymentOrderClient(ts.URL, "ak_once_sse", ts.Client())
		if err != nil {
			t.Fatal(err)
		}

		var saveCount atomic.Int32
		store := &hookedResultStore{
			inner: NewMemoryFulfillmentResultStore(),
			afterSave: func(_ string, _ FulfillmentResult) {
				if saveCount.Add(1) == 1 {
					advance(3 * time.Minute)
				}
			},
		}

		orch := DigestFulfillmentOrchestrator{
			Fulfillment:     client,
			Results:         store,
			FulfillmentMode: FulfillmentModeDigest,
			Clock:           clockFn,
		}
		payment := confirmedPaymentForDigestTest()
		payment.Order.PaymentOrderID = "ord_once_sse"
		payment.Settlement.PaymentOrderID = "ord_once_sse"

		execCount := 0
		rec1 := newDeadlineRecorder()
		req1 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		_, err1 := orch.FulfillSSE(context.Background(), rec1, req1, payment, func(_ context.Context, _ DigestFulfillmentInvocation, _ *http.Request, stream *DigestStreamWriter) error {
			execCount++
			_, wErr := stream.Write([]byte("data: once-sse\n\n"))
			return wErr
		})
		var sdkErr *SDKError
		if !errors.As(err1, &sdkErr) || sdkErr.Code != CodeFulfillmentLeaseLost {
			t.Fatalf("expected CodeFulfillmentLeaseLost on attempt 1, got %v", err1)
		}
		if strings.Contains(rec1.Body.String(), DefaultSSETerminator) {
			t.Fatalf("attempt 1 must not write terminator when lease expired during save: %q", rec1.Body.String())
		}

		// 新租约（AttemptCount=2）直接从 attempt/1 恢复完整 SSE 流并补交摘要，写出 [DONE]，且 executor 只跑过 1 次。
		rec2 := newDeadlineRecorder()
		req2 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		out2, err2 := orch.FulfillSSE(context.Background(), rec2, req2, payment, func(_ context.Context, _ DigestFulfillmentInvocation, _ *http.Request, _ *DigestStreamWriter) error {
			execCount++
			t.Fatal("must not re-execute SSE business when attempt 1 body already persisted")
			return nil
		})
		wantSSE := "data: once-sse\n\n" + DefaultSSETerminator
		if err2 != nil || out2.FulfillmentStatus != "SUCCEEDED" || execCount != 1 || rec2.Body.String() != wantSSE {
			t.Fatalf("out2=%+v err2=%v exec=%d body=%q", out2, err2, execCount, rec2.Body.String())
		}
	})

	t.Run("JSONExecutorFinishesRightAsLeaseExpiresStillPersistsSlotAndRecoversOnce", func(t *testing.T) {
		var clockMu sync.Mutex
		now := time.Date(2026, 12, 1, 13, 0, 0, 0, time.UTC)
		clockFn := func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		}
		advance := func(d time.Duration) {
			clockMu.Lock()
			now = now.Add(d)
			clockMu.Unlock()
		}

		idemSrv := newStatefulFulfillmentIdemServer(clockFn, 2*time.Minute, 30*time.Minute)
		idemSrv.seedOrder("ord_post_exec_exp", reqHash, FulfillmentModeDigest)
		ts := httptest.NewServer(idemSrv)
		defer ts.Close()

		client, err := NewHTTPPaymentOrderClient(ts.URL, "ak_post_exec", ts.Client())
		if err != nil {
			t.Fatal(err)
		}

		orch := DigestFulfillmentOrchestrator{
			Fulfillment:     client,
			Results:         NewMemoryFulfillmentResultStore(),
			FulfillmentMode: FulfillmentModeDigest,
			Clock:           clockFn,
		}
		payment := confirmedPaymentForDigestTest()
		payment.Order.PaymentOrderID = "ord_post_exec_exp"
		payment.Settlement.PaymentOrderID = "ord_post_exec_exp"

		execCount := 0
		req1 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		_, err1 := orch.FulfillJSON(context.Background(), req1, payment, func(context.Context, DigestFulfillmentInvocation, *http.Request) (FulfillmentResult, error) {
			execCount++
			// 业务执行刚刚完成返回前，租约恰好过期。
			advance(3 * time.Minute)
			return FulfillmentResult{StatusCode: http.StatusOK, Body: []byte(`{"answer":"saved-on-slot-1"}`)}, nil
		})
		var sdkErr *SDKError
		if !errors.As(err1, &sdkErr) || sdkErr.Code != CodeFulfillmentLeaseLost {
			t.Fatalf("expected CodeFulfillmentLeaseLost, got %v", err1)
		}

		req2 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		out2, err2 := orch.FulfillJSON(context.Background(), req2, payment, func(context.Context, DigestFulfillmentInvocation, *http.Request) (FulfillmentResult, error) {
			execCount++
			t.Fatal("must not re-execute business when attempt 1 already completed execution")
			return FulfillmentResult{}, nil
		})
		if err2 != nil || out2.FulfillmentStatus != "SUCCEEDED" || execCount != 1 || string(out2.Result.Body) != `{"answer":"saved-on-slot-1"}` {
			t.Fatalf("out2=%+v err2=%v exec=%d", out2, err2, execCount)
		}
	})
}

// 覆盖四审 P1 #2：缓存读取（Load）使用独立超时上下文，若读取期间租约已到期才返回未命中，JSON 与 SSE 均绝不启动 executor。
func TestDigestFulfillmentLeaseExpiresDuringCacheLoadNeverStartsExecutor(t *testing.T) {
	reqHash := strings.Repeat("a", 64)

	t.Run("JSONCacheLoadExpiresLeaseBeforeMissReturns", func(t *testing.T) {
		var clockMu sync.Mutex
		now := time.Date(2026, 12, 1, 14, 0, 0, 0, time.UTC)
		clockFn := func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		}
		advance := func(d time.Duration) {
			clockMu.Lock()
			now = now.Add(d)
			clockMu.Unlock()
		}

		idemSrv := newStatefulFulfillmentIdemServer(clockFn, 2*time.Minute, 30*time.Minute)
		idemSrv.seedOrder("ord_load_exp_json", reqHash, FulfillmentModeDigest)
		ts := httptest.NewServer(idemSrv)
		defer ts.Close()

		client, err := NewHTTPPaymentOrderClient(ts.URL, "ak_load_exp", ts.Client())
		if err != nil {
			t.Fatal(err)
		}

		var expireOnce sync.Once
		store := &hookedResultStore{
			inner: NewMemoryFulfillmentResultStore(),
			beforeLoad: func(string) {
				expireOnce.Do(func() {
					advance(3 * time.Minute)
				})
			},
		}
		orch := DigestFulfillmentOrchestrator{
			Fulfillment:     client,
			Results:         store,
			FulfillmentMode: FulfillmentModeDigest,
			Clock:           clockFn,
		}
		payment := confirmedPaymentForDigestTest()
		payment.Order.PaymentOrderID = "ord_load_exp_json"
		payment.Settlement.PaymentOrderID = "ord_load_exp_json"

		execCalled := false
		req := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		_, err = orch.FulfillJSON(context.Background(), req, payment, func(context.Context, DigestFulfillmentInvocation, *http.Request) (FulfillmentResult, error) {
			execCalled = true
			return FulfillmentResult{StatusCode: http.StatusOK, Body: []byte(`{"bad":"ran"}`)}, nil
		})
		var sdkErr *SDKError
		if !errors.As(err, &sdkErr) || sdkErr.Code != CodeFulfillmentLeaseLost {
			t.Fatalf("expected CodeFulfillmentLeaseLost when lease expired during Load, got %v", err)
		}
		if execCalled {
			t.Fatalf("JSON executor must never start after lease expired during cache Load")
		}
	})

	t.Run("SSECacheLoadExpiresLeaseBeforeMissReturns", func(t *testing.T) {
		var clockMu sync.Mutex
		now := time.Date(2026, 12, 1, 14, 30, 0, 0, time.UTC)
		clockFn := func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		}
		advance := func(d time.Duration) {
			clockMu.Lock()
			now = now.Add(d)
			clockMu.Unlock()
		}

		idemSrv := newStatefulFulfillmentIdemServer(clockFn, 2*time.Minute, 30*time.Minute)
		idemSrv.seedOrder("ord_load_exp_sse", reqHash, FulfillmentModeDigest)
		ts := httptest.NewServer(idemSrv)
		defer ts.Close()

		client, err := NewHTTPPaymentOrderClient(ts.URL, "ak_load_exp_sse", ts.Client())
		if err != nil {
			t.Fatal(err)
		}

		var expireOnce sync.Once
		store := &hookedResultStore{
			inner: NewMemoryFulfillmentResultStore(),
			beforeLoad: func(string) {
				expireOnce.Do(func() {
					advance(3 * time.Minute)
				})
			},
		}
		orch := DigestFulfillmentOrchestrator{
			Fulfillment:     client,
			Results:         store,
			FulfillmentMode: FulfillmentModeDigest,
			Clock:           clockFn,
		}
		payment := confirmedPaymentForDigestTest()
		payment.Order.PaymentOrderID = "ord_load_exp_sse"
		payment.Settlement.PaymentOrderID = "ord_load_exp_sse"

		execCalled := false
		rec := newDeadlineRecorder()
		req := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		_, err = orch.FulfillSSE(context.Background(), rec, req, payment, func(context.Context, DigestFulfillmentInvocation, *http.Request, *DigestStreamWriter) error {
			execCalled = true
			return nil
		})
		var sdkErr *SDKError
		if !errors.As(err, &sdkErr) || sdkErr.Code != CodeFulfillmentLeaseLost {
			t.Fatalf("expected CodeFulfillmentLeaseLost when lease expired during SSE Load, got %v", err)
		}
		if execCalled || rec.Flushed || rec.Header().Get(PaymentResponseHeader) != "" || rec.Body.Len() != 0 {
			t.Fatalf("SSE must not flush headers or start executor after lease expired during Load: exec=%v flushed=%v hdr=%q body=%q",
				execCalled, rec.Flushed, rec.Header().Get(PaymentResponseHeader), rec.Body.String())
		}
	})
}

// 覆盖四审/五审 P1：当旧租约尚未提交落盘即发生租约到期、新租约查不到旧结果并进入 executor 时，
// 验证：
//  1. 业务副作用按 InvocationID（payment_order_id）幂等；或
//  2. 本地数据库事务对 InvocationID 施加订单级唯一/排他约束，并将业务副作用与订单级 ResultKey 原子提交（含新旧租约事务重叠提交的两种先后顺序与顺序接管），
//     均严格保证业务副作用只提交一次，且已提交结果与最终回放一致。
func TestDigestFulfillmentSingleExecutionAcrossBlockedSaveViaOrderIdempotencyOrAtomicCommit(t *testing.T) {
	reqHash := strings.Repeat("a", 64)

	t.Run("OrderIDIdempotentSideEffectWhenAttempt1SaveBlocksPastExpiry", func(t *testing.T) {
		var clockMu sync.Mutex
		now := time.Date(2026, 12, 1, 15, 0, 0, 0, time.UTC)
		clockFn := func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		}
		advance := func(d time.Duration) {
			clockMu.Lock()
			now = now.Add(d)
			clockMu.Unlock()
		}

		idemSrv := newStatefulFulfillmentIdemServer(clockFn, 2*time.Minute, 30*time.Minute)
		idemSrv.seedOrder("ord_idem_side_effect", reqHash, FulfillmentModeDigest)
		ts := httptest.NewServer(idemSrv)
		defer ts.Close()

		client, err := NewHTTPPaymentOrderClient(ts.URL, "ak_idem_fx", ts.Client())
		if err != nil {
			t.Fatal(err)
		}

		// 模拟上游/账本以 InvocationID（payment_order_id）做业务副作用幂等。
		var ledgerMu sync.Mutex
		sideEffectLedger := make(map[string][]byte)
		sideEffectExecutions := 0
		runIdempotentBusiness := func(invocationID string) []byte {
			ledgerMu.Lock()
			defer ledgerMu.Unlock()
			if existing, ok := sideEffectLedger[invocationID]; ok {
				return append([]byte(nil), existing...)
			}
			sideEffectExecutions++
			payload := []byte(`{"order":"` + invocationID + `","effect_seq":1}`)
			sideEffectLedger[invocationID] = payload
			return append([]byte(nil), payload...)
		}

		saveBlocked := make(chan struct{})
		releaseSave := make(chan struct{})
		var blockOnce sync.Once
		store := &hookedResultStore{
			inner: NewMemoryFulfillmentResultStore(),
			beforeSave: func(key string, _ FulfillmentResult) {
				if strings.HasSuffix(key, "/attempt/1") {
					blockOnce.Do(func() {
						close(saveBlocked)
						<-releaseSave
					})
				}
			},
		}

		orch := DigestFulfillmentOrchestrator{
			Fulfillment:     client,
			Results:         store,
			FulfillmentMode: FulfillmentModeDigest,
			Clock:           clockFn,
		}
		payment := confirmedPaymentForDigestTest()
		payment.Order.PaymentOrderID = "ord_idem_side_effect"
		payment.Settlement.PaymentOrderID = "ord_idem_side_effect"

		executorFn := func(_ context.Context, inv DigestFulfillmentInvocation, _ *http.Request) (FulfillmentResult, error) {
			body := runIdempotentBusiness(inv.InvocationID)
			return FulfillmentResult{StatusCode: http.StatusOK, Body: body}, nil
		}

		var inst1Err error
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			req1 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
			_, inst1Err = orch.FulfillJSON(context.Background(), req1, payment, executorFn)
		}()

		<-saveBlocked
		advance(3 * time.Minute) // 租约 1 过期，此时 attempt/1 的 Save 仍阻塞未落盘

		req2 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		out2, err2 := orch.FulfillJSON(context.Background(), req2, payment, executorFn)
		if err2 != nil || out2.FulfillmentStatus != "SUCCEEDED" {
			t.Fatalf("instance 2 should succeed: out2=%+v err2=%v", out2, err2)
		}

		close(releaseSave)
		wg.Wait()
		if !errors.Is(inst1Err, ErrFulfillmentLeaseLost) {
			t.Fatalf("expected ErrFulfillmentLeaseLost on blocked attempt 1, got %v", inst1Err)
		}

		req3 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		out3, err3 := orch.FulfillJSON(context.Background(), req3, payment, executorFn)
		if err3 != nil || !out3.Reused || string(out3.Result.Body) != string(out2.Result.Body) {
			t.Fatalf("replay mismatch: out3=%+v err3=%v", out3, err3)
		}
		if sideEffectExecutions != 1 {
			t.Fatalf("expected business side effect to execute strictly once, got %d", sideEffectExecutions)
		}
	})

	// 模拟具备订单级唯一约束（UNIQUE(invocation_id)）的本地事务存储：
	// 未 Commit 的暂存副作用与结果对外不可见；Commit 时原子校验 InvocationID 唯一约束并同时写入副作用账本与订单级 ResultKey，冲突时整体回滚。
	errOrderUniqueConflict := errors.New("unique constraint violation on invocation_id")
	type orderScopedTxDB struct {
		mu                   sync.Mutex
		results              *MemoryFulfillmentResultStore
		committedSideEffects map[string]string
		commitCount          int
	}
	newOrderScopedTxDB := func() *orderScopedTxDB {
		return &orderScopedTxDB{
			results:              NewMemoryFulfillmentResultStore(),
			committedSideEffects: make(map[string]string),
		}
	}
	commitOrderAtomic := func(db *orderScopedTxDB, invocationID, resultKey, sideEffectTag string, res FulfillmentResult) error {
		db.mu.Lock()
		defer db.mu.Unlock()
		if invocationID == "" || resultKey == "" {
			return errors.New("missing invocationID or order-scoped resultKey")
		}
		if _, exists := db.committedSideEffects[invocationID]; exists {
			return errOrderUniqueConflict
		}
		if err := db.results.Save(context.Background(), resultKey, res); err != nil {
			return err
		}
		db.committedSideEffects[invocationID] = sideEffectTag
		db.commitCount++
		return nil
	}

	t.Run("OverlappingTransactionsNewLeaseCommitsFirstStaleTxRollsBack", func(t *testing.T) {
		var clockMu sync.Mutex
		now := time.Date(2026, 12, 1, 16, 0, 0, 0, time.UTC)
		clockFn := func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		}
		advance := func(d time.Duration) {
			clockMu.Lock()
			now = now.Add(d)
			clockMu.Unlock()
		}

		const orderID = "ord_overlap_new_commits_first"
		idemSrv := newStatefulFulfillmentIdemServer(clockFn, 2*time.Minute, 30*time.Minute)
		idemSrv.seedOrder(orderID, reqHash, FulfillmentModeDigest)
		ts := httptest.NewServer(idemSrv)
		defer ts.Close()

		client, err := NewHTTPPaymentOrderClient(ts.URL, "ak_overlap_1", ts.Client())
		if err != nil {
			t.Fatal(err)
		}

		db := newOrderScopedTxDB()
		orch := DigestFulfillmentOrchestrator{
			Fulfillment:     client,
			Results:         db.results,
			FulfillmentMode: FulfillmentModeDigest,
			Clock:           clockFn,
		}
		payment := confirmedPaymentForDigestTest()
		payment.Order.PaymentOrderID = orderID
		payment.Settlement.PaymentOrderID = orderID

		tx1ReadyBeforeCommit := make(chan struct{})
		releaseTx1Commit := make(chan struct{})

		// 旧实例（Lease 1）：进入 executor 开启事务但尚未 Commit。
		var err1 error
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			req1 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
			_, err1 = orch.FulfillJSON(context.Background(), req1, payment, func(_ context.Context, inv DigestFulfillmentInvocation, _ *http.Request) (FulfillmentResult, error) {
				staged := FulfillmentResult{StatusCode: http.StatusOK, Body: []byte(`{"winner":"stale-tx-1"}`)}
				close(tx1ReadyBeforeCommit)
				<-releaseTx1Commit
				if cErr := commitOrderAtomic(db, inv.InvocationID, inv.ResultKey, "stale-tx-1", staged); cErr != nil {
					return FulfillmentResult{}, cErr
				}
				return staged, nil
			})
		}()

		<-tx1ReadyBeforeCommit
		advance(3 * time.Minute) // 租约 1 到期，此时 tx1 尚未提交，Results 中无缓存

		// 新实例（Lease 2）：查不到旧结果，进入 executor 开启重叠事务并先行 Commit 成功。
		req2 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		out2, err2 := orch.FulfillJSON(context.Background(), req2, payment, func(_ context.Context, inv DigestFulfillmentInvocation, _ *http.Request) (FulfillmentResult, error) {
			staged := FulfillmentResult{StatusCode: http.StatusOK, Body: []byte(`{"winner":"fresh-tx-2"}`)}
			if cErr := commitOrderAtomic(db, inv.InvocationID, inv.ResultKey, "fresh-tx-2", staged); cErr != nil {
				return FulfillmentResult{}, cErr
			}
			return staged, nil
		})
		if err2 != nil || out2.FulfillmentStatus != "SUCCEEDED" || string(out2.Result.Body) != `{"winner":"fresh-tx-2"}` {
			t.Fatalf("expected overlapping new lease tx2 to commit and succeed, got out2=%+v err2=%v", out2, err2)
		}

		// 放行旧实例尝试 Commit：因 InvocationID 唯一约束冲突回滚副作用，且因租约过期返回 ErrFulfillmentLeaseLost。
		close(releaseTx1Commit)
		wg.Wait()
		if !errors.Is(err1, ErrFulfillmentLeaseLost) {
			t.Fatalf("expected stale overlapping tx1 to return ErrFulfillmentLeaseLost, got %v", err1)
		}

		db.mu.Lock()
		commits := db.commitCount
		winnerEffect := db.committedSideEffects[orderID]
		db.mu.Unlock()
		if commits != 1 || winnerEffect != "fresh-tx-2" {
			t.Fatalf("expected strictly 1 committed side effect (fresh-tx-2), got commits=%d winner=%q", commits, winnerEffect)
		}

		// 第 3 次重放：直接复用已提交结果，不再进入 executor。
		req3 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		out3, err3 := orch.FulfillJSON(context.Background(), req3, payment, func(context.Context, DigestFulfillmentInvocation, *http.Request) (FulfillmentResult, error) {
			t.Fatal("replay must not invoke executor")
			return FulfillmentResult{}, nil
		})
		if err3 != nil || !out3.Reused || string(out3.Result.Body) != `{"winner":"fresh-tx-2"}` {
			t.Fatalf("replay mismatch: out3=%+v err3=%v", out3, err3)
		}
	})

	t.Run("OverlappingTransactionsOldTxCommitsWhileNewLeaseInExecutor", func(t *testing.T) {
		var clockMu sync.Mutex
		now := time.Date(2026, 12, 1, 16, 30, 0, 0, time.UTC)
		clockFn := func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		}
		advance := func(d time.Duration) {
			clockMu.Lock()
			now = now.Add(d)
			clockMu.Unlock()
		}

		const orderID = "ord_overlap_old_commits_first"
		idemSrv := newStatefulFulfillmentIdemServer(clockFn, 2*time.Minute, 30*time.Minute)
		idemSrv.seedOrder(orderID, reqHash, FulfillmentModeDigest)
		ts := httptest.NewServer(idemSrv)
		defer ts.Close()

		client, err := NewHTTPPaymentOrderClient(ts.URL, "ak_overlap_2", ts.Client())
		if err != nil {
			t.Fatal(err)
		}

		db := newOrderScopedTxDB()
		orch := DigestFulfillmentOrchestrator{
			Fulfillment:     client,
			Results:         db.results,
			FulfillmentMode: FulfillmentModeDigest,
			Clock:           clockFn,
		}
		payment := confirmedPaymentForDigestTest()
		payment.Order.PaymentOrderID = orderID
		payment.Settlement.PaymentOrderID = orderID

		tx1EnteredExecutor := make(chan struct{})
		tx2EnteredExecutor := make(chan struct{})
		tx1Committed := make(chan struct{})

		// 旧实例（Lease 1）：进入 executor，等待新实例也进入 executor（形成两笔事务重叠）后抢先完成 Commit。
		var err1 error
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			req1 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
			_, err1 = orch.FulfillJSON(context.Background(), req1, payment, func(_ context.Context, inv DigestFulfillmentInvocation, _ *http.Request) (FulfillmentResult, error) {
				staged := FulfillmentResult{StatusCode: http.StatusOK, Body: []byte(`{"winner":"tx-1-wins"}`)}
				close(tx1EnteredExecutor)
				<-tx2EnteredExecutor
				if cErr := commitOrderAtomic(db, inv.InvocationID, inv.ResultKey, "tx-1-wins", staged); cErr != nil {
					return FulfillmentResult{}, cErr
				}
				close(tx1Committed)
				return staged, nil
			})
		}()

		<-tx1EnteredExecutor
		advance(3 * time.Minute) // 租约 1 到期，此时 tx1 仍未提交

		// 新实例（Lease 2）：loadResultForLease 未命中，进入 executor 与 tx1 重叠；待 tx1 抢先 Commit 后，tx2 Commit 触发 InvocationID 唯一约束冲突回滚。
		req2 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		out2, err2 := orch.FulfillJSON(context.Background(), req2, payment, func(_ context.Context, inv DigestFulfillmentInvocation, _ *http.Request) (FulfillmentResult, error) {
			staged := FulfillmentResult{StatusCode: http.StatusOK, Body: []byte(`{"winner":"tx-2-loses"}`)}
			close(tx2EnteredExecutor)
			<-tx1Committed
			if cErr := commitOrderAtomic(db, inv.InvocationID, inv.ResultKey, "tx-2-loses", staged); cErr != nil {
				return FulfillmentResult{}, cErr
			}
			return staged, nil
		})
		wg.Wait()

		if !errors.Is(err1, ErrFulfillmentLeaseLost) {
			t.Fatalf("expected expired old lease to abort with ErrFulfillmentLeaseLost after committing local tx, got %v", err1)
		}
		if err2 != nil || out2.FulfillmentStatus != "SUCCEEDED" || string(out2.Result.Body) != `{"winner":"tx-1-wins"}` {
			t.Fatalf("expected active new lease to recover committed ResultKey from tx1 without failing order, got out2=%+v err2=%v", out2, err2)
		}

		db.mu.Lock()
		commits := db.commitCount
		winnerEffect := db.committedSideEffects[orderID]
		db.mu.Unlock()
		if commits != 1 || winnerEffect != "tx-1-wins" {
			t.Fatalf("expected strictly 1 committed side effect (tx-1-wins), got commits=%d winner=%q", commits, winnerEffect)
		}
		idemSrv.mu.Lock()
		failCount := idemSrv.failCalls
		idemSrv.mu.Unlock()
		if failCount != 0 {
			t.Fatalf("expected 0 FailFulfillment calls when overlapping tx1 already committed ResultKey, got %d", failCount)
		}

		// 第 3 次重放：直接返回 tx-1-wins。
		req3 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		out3, err3 := orch.FulfillJSON(context.Background(), req3, payment, func(context.Context, DigestFulfillmentInvocation, *http.Request) (FulfillmentResult, error) {
			t.Fatal("replay must not invoke executor")
			return FulfillmentResult{}, nil
		})
		if err3 != nil || !out3.Reused || string(out3.Result.Body) != `{"winner":"tx-1-wins"}` {
			t.Fatalf("replay mismatch: out3=%+v err3=%v", out3, err3)
		}
	})

	t.Run("SequentialAtomicCommitCoincidingWithExpiryNextLeaseSkipsExecutor", func(t *testing.T) {
		var clockMu sync.Mutex
		now := time.Date(2026, 12, 1, 17, 0, 0, 0, time.UTC)
		clockFn := func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		}
		advance := func(d time.Duration) {
			clockMu.Lock()
			now = now.Add(d)
			clockMu.Unlock()
		}

		const orderID = "ord_atomic_seq_base"
		idemSrv := newStatefulFulfillmentIdemServer(clockFn, 2*time.Minute, 30*time.Minute)
		idemSrv.seedOrder(orderID, reqHash, FulfillmentModeDigest)
		ts := httptest.NewServer(idemSrv)
		defer ts.Close()

		client, err := NewHTTPPaymentOrderClient(ts.URL, "ak_atomic_seq", ts.Client())
		if err != nil {
			t.Fatal(err)
		}

		db := newOrderScopedTxDB()
		orch := DigestFulfillmentOrchestrator{
			Fulfillment:     client,
			Results:         db.results,
			FulfillmentMode: FulfillmentModeDigest,
			Clock:           clockFn,
		}
		payment := confirmedPaymentForDigestTest()
		payment.Order.PaymentOrderID = orderID
		payment.Settlement.PaymentOrderID = orderID

		executorCalls := 0
		req1 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		_, err1 := orch.FulfillJSON(context.Background(), req1, payment, func(_ context.Context, inv DigestFulfillmentInvocation, _ *http.Request) (FulfillmentResult, error) {
			executorCalls++
			res := FulfillmentResult{StatusCode: http.StatusOK, Body: []byte(`{"atomic":"committed"}`)}
			if cErr := commitOrderAtomic(db, inv.InvocationID, inv.ResultKey, "seq-tx-1", res); cErr != nil {
				return FulfillmentResult{}, cErr
			}
			advance(3 * time.Minute) // 原子提交刚完成，租约到期
			return res, nil
		})
		if !errors.Is(err1, ErrFulfillmentLeaseLost) {
			t.Fatalf("expected ErrFulfillmentLeaseLost after atomic commit coincided with expiry, got %v", err1)
		}

		// Attempt 2：loadResultForLease 直接命中事务已提交的订单级 ResultKey，绝不进入 executor。
		req2 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		out2, err2 := orch.FulfillJSON(context.Background(), req2, payment, func(context.Context, DigestFulfillmentInvocation, *http.Request) (FulfillmentResult, error) {
			executorCalls++
			t.Fatal("must not enter executor when prior atomic transaction already committed ResultKey")
			return FulfillmentResult{}, nil
		})
		if err2 != nil || out2.FulfillmentStatus != "SUCCEEDED" || string(out2.Result.Body) != `{"atomic":"committed"}` {
			t.Fatalf("out2=%+v err2=%v", out2, err2)
		}
		if executorCalls != 1 || db.commitCount != 1 {
			t.Fatalf("expected single execution and single atomic commit: exec=%d committed=%d", executorCalls, db.commitCount)
		}
	})
}

// 覆盖六审 P2：JSON 在 executor 返回错误后尝试读取订单级 ResultKey 恢复时，严格区分“存储读取故障”与“确认结果不存在”：
//   - 存储读取故障（如结果仓库瞬时不可用）：返回可重试恢复错误，绝不调用 FailFulfillment 将已提交订单误记为业务失败或耗尽重试机会；
//   - 确认结果不存在（ErrFulfillmentResultNotFound）：正常调用 FailFulfillment 登记业务失败。
func TestDigestFulfillmentJSONRecoveryReadFailureDoesNotMarkBusinessFailure(t *testing.T) {
	reqHash := strings.Repeat("a", 64)

	t.Run("TransientRecoveryReadErrorDoesNotCallFailAndRecoversOnFinalAttempt", func(t *testing.T) {
		var clockMu sync.Mutex
		now := time.Date(2026, 12, 2, 13, 0, 0, 0, time.UTC)
		clockFn := func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		}
		advance := func(d time.Duration) {
			clockMu.Lock()
			now = now.Add(d)
			clockMu.Unlock()
		}

		const orderID = "ord_rec_read_err_recover"
		idemSrv := newStatefulFulfillmentIdemServer(clockFn, 2*time.Minute, 30*time.Minute)
		idemSrv.seedOrderWithMaxAttempts(orderID, reqHash, FulfillmentModeDigest, 3)
		ts := httptest.NewServer(idemSrv)
		defer ts.Close()

		client, err := NewHTTPPaymentOrderClient(ts.URL, "ak_rec_read", ts.Client())
		if err != nil {
			t.Fatal(err)
		}

		var dbMu sync.Mutex
		memResults := NewMemoryFulfillmentResultStore()
		committed := make(map[string]string)
		commitAtomic := func(invID, resKey, tag string, res FulfillmentResult) error {
			dbMu.Lock()
			defer dbMu.Unlock()
			if _, ok := committed[invID]; ok {
				// 业务层将唯一约束冲突包装为不可重试冲突错误；若误走 FailFulfillment 会直接把订单打入 COMPENSATION_REQUIRED。
				return &FulfillmentFailure{
					Cause:     errors.New("duplicate invocation_id"),
					Code:      "DUPLICATE_INVOCATION",
					Reason:    "invocation already committed",
					Retryable: false,
				}
			}
			if sErr := memResults.Save(context.Background(), resKey, res); sErr != nil {
				return sErr
			}
			committed[invID] = tag
			return nil
		}

		var injectReadOutage atomic.Bool
		store := &hookedResultStore{
			inner: memResults,
			loadErrFn: func(key string) error {
				if injectReadOutage.Load() && key == "digest-result://"+orderID {
					return errors.New("result store read timeout")
				}
				return nil
			},
		}

		orch := DigestFulfillmentOrchestrator{
			Fulfillment:     client,
			Results:         store,
			FulfillmentMode: FulfillmentModeDigest,
			Clock:           clockFn,
		}
		payment := confirmedPaymentForDigestTest()
		payment.Order.PaymentOrderID = orderID
		payment.Settlement.PaymentOrderID = orderID

		tx1Entered := make(chan struct{})
		tx2Entered := make(chan struct{})
		tx1Committed := make(chan struct{})

		var err1 error
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			req1 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
			_, err1 = orch.FulfillJSON(context.Background(), req1, payment, func(_ context.Context, inv DigestFulfillmentInvocation, _ *http.Request) (FulfillmentResult, error) {
				res := FulfillmentResult{StatusCode: http.StatusOK, Body: []byte(`{"winner":"tx-1-committed"}`)}
				close(tx1Entered)
				<-tx2Entered
				if cErr := commitAtomic(inv.InvocationID, inv.ResultKey, "tx-1", res); cErr != nil {
					return FulfillmentResult{}, cErr
				}
				close(tx1Committed)
				return res, nil
			})
		}()

		<-tx1Entered
		advance(3 * time.Minute) // 租约 1 到期，tx1 尚未提交

		// Attempt 2：进入 executor 后 tx1 抢先提交；随后结果仓库发生瞬时读故障，tx2 Commit 冲突报错后恢复读取也失败。
		req2 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		_, err2 := orch.FulfillJSON(context.Background(), req2, payment, func(_ context.Context, inv DigestFulfillmentInvocation, _ *http.Request) (FulfillmentResult, error) {
			res := FulfillmentResult{StatusCode: http.StatusOK, Body: []byte(`{"winner":"tx-2"}`)}
			close(tx2Entered)
			<-tx1Committed
			injectReadOutage.Store(true)
			if cErr := commitAtomic(inv.InvocationID, inv.ResultKey, "tx-2", res); cErr != nil {
				return FulfillmentResult{}, cErr
			}
			return res, nil
		})
		wg.Wait()

		if !errors.Is(err1, ErrFulfillmentLeaseLost) {
			t.Fatalf("expected ErrFulfillmentLeaseLost on expired lease 1, got %v", err1)
		}
		var sdkErr *SDKError
		if !errors.As(err2, &sdkErr) || sdkErr.Code != CodeFulfillmentResultInvalid || !sdkErr.Retryable {
			t.Fatalf("expected retryable CodeFulfillmentResultInvalid on transient recovery read failure, got %T %+v", err2, err2)
		}
		idemSrv.mu.Lock()
		failCalls := idemSrv.failCalls
		orderStatus := idemSrv.orders[orderID].status
		idemSrv.mu.Unlock()
		if failCalls != 0 || orderStatus == "COMPENSATION_REQUIRED" {
			t.Fatalf("must not call FailFulfillment on recovery read error: failCalls=%d status=%s", failCalls, orderStatus)
		}

		// 存储恢复且租约 2 自然到期后，第 3 次（最后一次 maxAttempts=3）尝试直接命中已提交的 ResultKey 收敛为 SUCCEEDED。
		injectReadOutage.Store(false)
		advance(3 * time.Minute)
		req3 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		out3, err3 := orch.FulfillJSON(context.Background(), req3, payment, func(context.Context, DigestFulfillmentInvocation, *http.Request) (FulfillmentResult, error) {
			t.Fatal("attempt 3 must recover committed ResultKey without invoking executor")
			return FulfillmentResult{}, nil
		})
		if err3 != nil || out3.FulfillmentStatus != "SUCCEEDED" || string(out3.Result.Body) != `{"winner":"tx-1-committed"}` {
			t.Fatalf("expected attempt 3 to recover and succeed, got out3=%+v err3=%v", out3, err3)
		}
	})

	t.Run("FinalAttemptRecoveryReadErrorDoesNotTransitionToCompensationRequired", func(t *testing.T) {
		var clockMu sync.Mutex
		now := time.Date(2026, 12, 2, 13, 30, 0, 0, time.UTC)
		clockFn := func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		}
		advance := func(d time.Duration) {
			clockMu.Lock()
			now = now.Add(d)
			clockMu.Unlock()
		}

		const orderID = "ord_final_attempt_read_err"
		idemSrv := newStatefulFulfillmentIdemServer(clockFn, 2*time.Minute, 30*time.Minute)
		// maxAttempts=2：第 2 次租约已是最后一次尝试，若误调 FailFulfillment（即便 Retryable=true）也会直接进入 COMPENSATION_REQUIRED。
		idemSrv.seedOrderWithMaxAttempts(orderID, reqHash, FulfillmentModeDigest, 2)
		ts := httptest.NewServer(idemSrv)
		defer ts.Close()

		client, err := NewHTTPPaymentOrderClient(ts.URL, "ak_final_rec", ts.Client())
		if err != nil {
			t.Fatal(err)
		}

		memResults := NewMemoryFulfillmentResultStore()
		var failBaseKeyLoad atomic.Bool
		store := &hookedResultStore{
			inner: memResults,
			loadErrFn: func(key string) error {
				if failBaseKeyLoad.Load() && key == "digest-result://"+orderID {
					return errors.New("storage backend unavailable")
				}
				return nil
			},
		}
		orch := DigestFulfillmentOrchestrator{
			Fulfillment:     client,
			Results:         store,
			FulfillmentMode: FulfillmentModeDigest,
			Clock:           clockFn,
		}
		payment := confirmedPaymentForDigestTest()
		payment.Order.PaymentOrderID = orderID
		payment.Settlement.PaymentOrderID = orderID

		tx1Entered := make(chan struct{})
		tx2Entered := make(chan struct{})
		tx1Done := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			req1 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
			_, _ = orch.FulfillJSON(context.Background(), req1, payment, func(_ context.Context, inv DigestFulfillmentInvocation, _ *http.Request) (FulfillmentResult, error) {
				res := FulfillmentResult{StatusCode: http.StatusOK, Body: []byte(`{"ok":true}`)}
				close(tx1Entered)
				<-tx2Entered
				_ = memResults.Save(context.Background(), inv.ResultKey, res)
				close(tx1Done)
				return res, nil
			})
		}()

		<-tx1Entered
		advance(3 * time.Minute) // 租约 1 过期

		req2 := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		_, err2 := orch.FulfillJSON(context.Background(), req2, payment, func(_ context.Context, _ DigestFulfillmentInvocation, _ *http.Request) (FulfillmentResult, error) {
			close(tx2Entered)
			<-tx1Done
			failBaseKeyLoad.Store(true)
			return FulfillmentResult{}, errors.New("unique violation on invocation_id")
		})
		wg.Wait()

		var sdkErr *SDKError
		if !errors.As(err2, &sdkErr) || sdkErr.Code != CodeFulfillmentResultInvalid || !sdkErr.Retryable {
			t.Fatalf("expected retryable CodeFulfillmentResultInvalid, got %T %+v", err2, err2)
		}
		idemSrv.mu.Lock()
		failCalls := idemSrv.failCalls
		status := idemSrv.orders[orderID].status
		idemSrv.mu.Unlock()
		if failCalls != 0 || status == "COMPENSATION_REQUIRED" {
			t.Fatalf("final attempt recovery read failure must not call FailFulfillment or enter COMPENSATION_REQUIRED: failCalls=%d status=%s", failCalls, status)
		}
	})

	t.Run("ConfirmedResultNotFoundStillCallsFailFulfillment", func(t *testing.T) {
		now := time.Date(2026, 12, 2, 14, 0, 0, 0, time.UTC)
		clockFn := func() time.Time { return now }

		const orderID = "ord_confirmed_not_found_fails"
		idemSrv := newStatefulFulfillmentIdemServer(clockFn, 2*time.Minute, 30*time.Minute)
		idemSrv.seedOrderWithMaxAttempts(orderID, reqHash, FulfillmentModeDigest, 3)
		ts := httptest.NewServer(idemSrv)
		defer ts.Close()

		client, err := NewHTTPPaymentOrderClient(ts.URL, "ak_not_found_fail", ts.Client())
		if err != nil {
			t.Fatal(err)
		}

		orch := DigestFulfillmentOrchestrator{
			Fulfillment:     client,
			Results:         NewMemoryFulfillmentResultStore(),
			FulfillmentMode: FulfillmentModeDigest,
			Clock:           clockFn,
		}
		payment := confirmedPaymentForDigestTest()
		payment.Order.PaymentOrderID = orderID
		payment.Settlement.PaymentOrderID = orderID

		req := httptest.NewRequest(http.MethodPost, "https://provider.example/v1/chat", nil)
		_, execErr := orch.FulfillJSON(context.Background(), req, payment, func(context.Context, DigestFulfillmentInvocation, *http.Request) (FulfillmentResult, error) {
			return FulfillmentResult{}, errors.New("upstream model failed")
		})
		var sdkErr *SDKError
		if !errors.As(execErr, &sdkErr) || sdkErr.Code != CodeFulfillmentRejected || !sdkErr.Retryable {
			t.Fatalf("expected retryable CodeFulfillmentRejected when ResultKey confirmed absent, got %T %+v", execErr, execErr)
		}
		idemSrv.mu.Lock()
		failCalls := idemSrv.failCalls
		status := idemSrv.orders[orderID].status
		idemSrv.mu.Unlock()
		if failCalls != 1 || status != "RETRYABLE" {
			t.Fatalf("expected 1 FailFulfillment call and RETRYABLE status, got failCalls=%d status=%s", failCalls, status)
		}
	})
}
