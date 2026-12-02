package agentpayprovider

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// PaymentResponseHeader 是 x402 结算确认响应头；Provider 必须原样透传
	// AgentPay 返回的 PAYMENT-RESPONSE，禁止自行构造。
	PaymentResponseHeader = "PAYMENT-RESPONSE"

	// DefaultSSETerminator 是默认的 SSE 正常结束标记。编排器仅在本地回放保存成功且
	// CompleteDigestFulfillment 确认成功后才写出该标记，避免保存或提交失败时客户端误判流正常结束。
	DefaultSSETerminator = "data: [DONE]\n\n"

	defaultMinRenewInterval   = 50 * time.Millisecond
	defaultPersistenceTimeout = 30 * time.Second
	defaultStreamWriteTimeout = 5 * time.Second
	maxDigestAttemptLookback  = 64
)

// DigestFulfillmentInvocation 是摘要履约交给业务执行器的上下文。
//
// InvocationID 恒等于 payment_order_id：
//   - 一旦结果写入 Results，SDK 在同租约重试、跨租约恢复、断流重放与回写失败恢复时均直接复用已存结果，绝不再次调用执行器；
//   - 若进程在产生业务副作用后、结果落盘前崩溃，或旧实例事务/Save 尚未提交即发生租约到期，新租约会查不到旧结果并携带相同的 InvocationID 进入执行器。
//     因此有外部副作用的业务层必须采用以下任一方式闭合并发/跨租约重叠窗口：
//     1. 以 InvocationID（payment_order_id）实现上游或业务账本的副作用幂等；
//     2. 在同一本地数据库事务内对 InvocationID（payment_order_id）施加订单级排他锁或唯一约束，并将业务状态变更与订单级 ResultKey 对应的 FulfillmentResult 原子提交（注意：不能仅按单次租约 attempt 键分别提交，否则新旧租约事务重叠时两笔事务都可能成功）。
type DigestFulfillmentInvocation struct {
	FulfillmentInvocation
	PaymentResponse string
	LeaseExpiresAt  time.Time
	LeaseVersion    int64
	// ResultKey 是当前订单唯一的订单级结果键。
	// 若业务层在本地事务中同时按 InvocationID 做订单级唯一/排他约束并原子写入 ResultKey，
	// 可保证即使新旧租约事务跨租约重叠，至多只有一笔事务能提交副作用与订单级结果。
	ResultKey string
}

// DigestJSONExecutor 执行 JSON 摘要履约业务；返回值将被本地持久化并仅提交 SHA-256 摘要。
// 为闭合落盘前崩溃或新旧租约执行重叠窗口，业务副作用须按 InvocationID（payment_order_id）幂等，或在事务内按 InvocationID 唯一/排他约束与订单级 ResultKey 原子提交。
type DigestJSONExecutor func(context.Context, DigestFulfillmentInvocation, *http.Request) (FulfillmentResult, error)

// DigestSSEExecutor 执行 SSE 摘要履约业务；通过 stream 写出非结束标记的业务事件，
// 正常结束标记由编排器在 CompleteDigestFulfillment 成功后统一写出。ctx 会在租约失效或到期时取消。
// 为闭合流式执行期间崩溃或末尾 Save 超时跨租约接管的窗口，有副作用的上游调用或账本须按 InvocationID（payment_order_id）幂等。
type DigestSSEExecutor func(context.Context, DigestFulfillmentInvocation, *http.Request, *DigestStreamWriter) error

// DigestFulfillmentOrchestrator 编排 X402-09 的 JSON 与 SSE 摘要履约：
//   - 付款未确认不执行业务；缓存加载后若租约已到期，绝不启动执行器
//   - 模式缺失或不匹配时终止，绝不落入 BODY StoreFulfillmentResult
//   - Start 每次调用使用独立幂等键获取最新租约/终态；CompleteDigest 幂等键绑定 lease_token 与 result_hash
//   - 本地回放按租约尝试槽位（attempt/<n>）与内容摘要键（sha256/<hash>）隔离持久化，已落盘结果跨租约直接恢复补交且迟到落盘不覆盖新回放；落盘前的端到端单次副作用由业务层按 InvocationID 幂等，或在事务内按 InvocationID 订单级唯一/排他约束与 ResultKey 原子提交保障
//   - SSE 强制校验底层连接（含 Unwrap 链）同时支持 SetWriteDeadline 与 Flush；首包前写入并刷新 PAYMENT-RESPONSE，正常结束标记仅在摘要提交成功后写出
type DigestFulfillmentOrchestrator struct {
	Payments           PaymentOrchestrator
	Fulfillment        DigestFulfillmentClient
	Results            FulfillmentResultStore
	ResultKey          FulfillmentResultKeyBuilder
	FulfillmentMode    string
	SSETerminator      []byte
	RenewInterval      time.Duration
	PersistenceTimeout time.Duration
	// StreamWriteTimeout 限制单次向客户端底层 ResponseWriter 写入或 Flush 的最长时间（同时受确认租约剩余时间封顶）。
	// 慢客户端停止读取导致阻塞超过该期限时，流写入将降级为客户端投递超时以保障业务收敛或按租约到期及时中止。为空时默认 5s。
	StreamWriteTimeout time.Duration
	Clock              func() time.Time
}

// DigestStreamWriter 封装 SSE 响应流：
//   - 要求底层 ResponseWriter（或 Unwrap 链）同时支持 ResponseController.SetWriteDeadline 与 Flush，所有写和刷新均在当前 handler goroutine 同步执行，绝不启动后台写协程
//   - 首包前写入并刷新 PAYMENT-RESPONSE
//   - 增量缓冲并计算 SHA-256，禁止业务层提前直接写出正常结束标记
//   - 底层 Write / Flush 强制绑定 min(StreamWriteTimeout, 租约剩余有效期) 截止时间，慢客户端无法卡死执行或绕过租约到期
//   - 客户端断连或慢读取超时（租约仍有效）时吸收底层投递错误并继续缓冲完整回放，使已执行结果可完成持久化并在重试时直接回放
type DigestStreamWriter struct {
	mu              sync.Mutex
	writer          http.ResponseWriter
	rc              *http.ResponseController
	paymentResponse string
	leaseCtrl       *leaseController
	writeTimeout    time.Duration
	terminator      []byte
	header          http.Header
	statusCode      int
	headerWritten   bool
	sealed          bool
	abortedByLease  bool
	clientErr       error

	hasher hash.Hash
	buf    bytes.Buffer
}

func supportsResponseFlush(writer http.ResponseWriter) bool {
	rw := writer
	for rw != nil {
		switch t := rw.(type) {
		case interface{ FlushError() error }:
			return true
		case http.Flusher:
			return true
		case interface{ Unwrap() http.ResponseWriter }:
			rw = t.Unwrap()
		default:
			return false
		}
	}
	return false
}

func ensureStreamSupport(writer http.ResponseWriter) (*http.ResponseController, error) {
	if writer == nil {
		return nil, ErrFulfillmentExecutorInvalid
	}
	if !supportsResponseFlush(writer) {
		return nil, &SDKError{
			Code:      CodeFulfillmentStreamUnsupported,
			Retryable: false,
			Cause:     fmt.Errorf("%w: %v", ErrFulfillmentStreamUnsupported, http.ErrNotSupported),
		}
	}
	rc := http.NewResponseController(writer)
	if err := rc.SetWriteDeadline(time.Time{}); err != nil {
		return nil, &SDKError{
			Code:      CodeFulfillmentStreamUnsupported,
			Retryable: false,
			Cause:     fmt.Errorf("%w: %v", ErrFulfillmentStreamUnsupported, err),
		}
	}
	return rc, nil
}

func newDigestStreamWriter(
	writer http.ResponseWriter,
	rc *http.ResponseController,
	paymentResponse string,
	leaseCtrl *leaseController,
	writeTimeout time.Duration,
	terminator []byte,
) *DigestStreamWriter {
	if rc == nil && writer != nil {
		rc = http.NewResponseController(writer)
	}
	if writeTimeout <= 0 {
		writeTimeout = defaultStreamWriteTimeout
	}
	return &DigestStreamWriter{
		writer:          writer,
		rc:              rc,
		paymentResponse: paymentResponse,
		leaseCtrl:       leaseCtrl,
		writeTimeout:    writeTimeout,
		terminator:      append([]byte(nil), terminator...),
		header:          make(http.Header),
		statusCode:      http.StatusOK,
		hasher:          sha256.New(),
	}
}

// Header 允许在首次 Write 前设置额外响应头（如自定义业务头）。
func (w *DigestStreamWriter) Header() http.Header {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.header
}

// SetTerminator 允许业务执行器在返回前自定义本次 SSE 的正常结束帧（如附带收据事件 + [DONE]）。
// 结束帧必须非空，且不会在 CompleteDigestFulfillment 成功前写给客户端。
func (w *DigestStreamWriter) SetTerminator(terminator []byte) error {
	if w.leaseCtrl != nil && w.leaseCtrl.checkExpired() {
		w.mu.Lock()
		w.abortedByLease = true
		w.mu.Unlock()
		return ErrFulfillmentLeaseLost
	}
	if len(terminator) == 0 {
		return ErrFulfillmentResultInvalid
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.sealed {
		return ErrFulfillmentResultInvalid
	}
	if w.buf.Len()+len(terminator) > maxFulfillmentResultBytes {
		return ErrFulfillmentResultTooLarge
	}
	if bytes.Contains(w.buf.Bytes(), terminator) {
		return ErrFulfillmentResultInvalid
	}
	w.terminator = append([]byte(nil), terminator...)
	return nil
}

// WriteHeader 确保首包前写出 PAYMENT-RESPONSE 与 SSE 响应头并 Flush。
func (w *DigestStreamWriter) WriteHeader(statusCode int) {
	if w.leaseCtrl != nil && w.leaseCtrl.checkExpired() {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.headerWritten || w.sealed {
		return
	}
	budget, err := w.writeBudgetLocked()
	if err != nil {
		return
	}
	if statusCode < 100 || statusCode > 599 {
		statusCode = http.StatusOK
	}
	w.statusCode = statusCode
	_ = w.writeHeaderLocked(budget)
}

func (w *DigestStreamWriter) writeBudgetLocked() (time.Duration, error) {
	budget := w.writeTimeout
	if budget <= 0 {
		budget = defaultStreamWriteTimeout
	}
	if w.leaseCtrl != nil {
		if w.leaseCtrl.checkExpired() {
			return 0, ErrFulfillmentLeaseLost
		}
		rem := w.leaseCtrl.remaining()
		if rem <= 0 {
			w.leaseCtrl.markLost()
			return 0, ErrFulfillmentLeaseLost
		}
		if rem < budget {
			budget = rem
		}
	}
	return budget, nil
}

func (w *DigestStreamWriter) writeHeaderLocked(budget time.Duration) error {
	if w.headerWritten || w.clientErr != nil {
		return w.clientErr
	}
	hdrSnap := w.header.Clone()
	payResp := w.paymentResponse
	status := w.statusCode
	writer := w.writer
	rc := w.rc

	var wroteStatus bool
	err := w.execWithDeadlineLocked(budget, func() error {
		dst := writer.Header()
		for k, vals := range hdrSnap {
			for _, v := range vals {
				dst.Add(k, v)
			}
		}
		if dst.Get("Content-Type") == "" {
			dst.Set("Content-Type", "text/event-stream; charset=utf-8")
		}
		if dst.Get("Cache-Control") == "" {
			dst.Set("Cache-Control", "no-cache")
		}
		if payResp != "" {
			dst.Set(PaymentResponseHeader, payResp)
		}
		writer.WriteHeader(status)
		wroteStatus = true
		return rc.Flush()
	})
	if wroteStatus || err == nil {
		w.headerWritten = true
	}
	return err
}

func (w *DigestStreamWriter) execWithDeadlineLocked(budget time.Duration, op func() error) error {
	if w.clientErr != nil {
		return w.clientErr
	}
	if budget <= 0 {
		w.clientErr = os.ErrDeadlineExceeded
		return w.clientErr
	}
	if w.rc == nil {
		w.clientErr = ErrFulfillmentStreamUnsupported
		return w.clientErr
	}
	wallDeadline := time.Now().Add(budget)
	if setErr := w.rc.SetWriteDeadline(wallDeadline); setErr != nil {
		w.clientErr = setErr
		return setErr
	}
	opErr := op()
	_ = w.rc.SetWriteDeadline(time.Time{})
	if opErr != nil {
		w.clientErr = opErr
	}
	return opErr
}

// Write 将非结束标记的原始 SSE 事件字节写入流并增量计算 SHA-256。
//   - 若租约已失效或阻塞期间到达确认租约期限，立即停止并返回 ErrFulfillmentLeaseLost。
//   - 若包含正常结束标记，拒绝直接写出并返回 ErrFulfillmentResultInvalid。
//   - 若客户端断连或慢读取超过 StreamWriteTimeout（且租约仍有效），记录投递错误但继续缓冲完整结果。
func (w *DigestStreamWriter) Write(p []byte) (int, error) {
	if w.leaseCtrl != nil && w.leaseCtrl.checkExpired() {
		w.mu.Lock()
		w.abortedByLease = true
		w.mu.Unlock()
		return 0, ErrFulfillmentLeaseLost
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	budget, err := w.writeBudgetLocked()
	if err != nil {
		w.abortedByLease = true
		return 0, err
	}
	if w.sealed {
		return 0, ErrFulfillmentResultInvalid
	}
	if len(p) == 0 {
		if !w.headerWritten {
			_ = w.writeHeaderLocked(budget)
			if w.leaseCtrl != nil && w.leaseCtrl.checkExpired() {
				w.abortedByLease = true
				return 0, ErrFulfillmentLeaseLost
			}
		}
		return 0, nil
	}
	if w.buf.Len()+len(p)+len(w.terminator) > maxFulfillmentResultBytes {
		return 0, ErrFulfillmentResultTooLarge
	}
	if len(w.terminator) > 0 && containsAcrossBoundary(w.buf.Bytes(), p, w.terminator) {
		return 0, ErrFulfillmentResultInvalid
	}

	if w.clientErr == nil {
		if !w.headerWritten {
			_ = w.writeHeaderLocked(budget)
		}
		if w.clientErr == nil {
			writeBudget, bErr := w.writeBudgetLocked()
			if bErr != nil {
				w.abortedByLease = true
				return 0, bErr
			}
			chunk := append([]byte(nil), p...)
			writer := w.writer
			rc := w.rc
			_ = w.execWithDeadlineLocked(writeBudget, func() error {
				if _, wErr := writer.Write(chunk); wErr != nil {
					return wErr
				}
				return rc.Flush()
			})
		}
	}
	// 若底层写入因租约到期而解除阻塞，必须按租约失效中止而非继续缓冲。
	if w.leaseCtrl != nil && w.leaseCtrl.checkExpired() {
		w.abortedByLease = true
		return 0, ErrFulfillmentLeaseLost
	}
	_, _ = w.hasher.Write(p)
	_, _ = w.buf.Write(p)
	return len(p), nil
}

// Flush 刷新底层响应流；受确认租约期限与 StreamWriteTimeout 截止保护。
func (w *DigestStreamWriter) Flush() {
	if w.leaseCtrl != nil && w.leaseCtrl.checkExpired() {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.sealed || w.clientErr != nil {
		return
	}
	budget, err := w.writeBudgetLocked()
	if err != nil {
		return
	}
	if !w.headerWritten {
		_ = w.writeHeaderLocked(budget)
		return
	}
	rc := w.rc
	_ = w.execWithDeadlineLocked(budget, func() error {
		return rc.Flush()
	})
	if w.leaseCtrl != nil {
		w.leaseCtrl.checkExpired()
	}
}

func (w *DigestStreamWriter) isAbortedByLease() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.abortedByLease
}

// seal 在不向客户端写出结束标记的前提下，把正常结束标记纳入本地回放缓冲与 SHA-256 摘要。
func (w *DigestStreamWriter) seal() (FulfillmentResult, string, []byte, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.abortedByLease {
		return FulfillmentResult{}, "", nil, ErrFulfillmentLeaseLost
	}
	if w.sealed || len(w.terminator) == 0 {
		return FulfillmentResult{}, "", nil, ErrFulfillmentResultInvalid
	}
	if w.buf.Len()+len(w.terminator) > maxFulfillmentResultBytes {
		return FulfillmentResult{}, "", nil, ErrFulfillmentResultTooLarge
	}
	w.sealed = true
	term := append([]byte(nil), w.terminator...)
	_, _ = w.hasher.Write(term)
	_, _ = w.buf.Write(term)
	sumHex := hex.EncodeToString(w.hasher.Sum(nil))

	hdr := w.header.Clone()
	if hdr.Get("Content-Type") == "" {
		hdr.Set("Content-Type", "text/event-stream; charset=utf-8")
	}
	if hdr.Get("Cache-Control") == "" {
		hdr.Set("Cache-Control", "no-cache")
	}
	res := FulfillmentResult{
		StatusCode: w.statusCode,
		Header:     hdr,
		Body:       append([]byte(nil), w.buf.Bytes()...),
	}
	return res, sumHex, term, nil
}

// writeTerminator 仅在 CompleteDigestFulfillment 确认成功后调用，在写超时保护下将正常结束标记写给客户端。
func (w *DigestStreamWriter) writeTerminator(term []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.clientErr != nil {
		return w.clientErr
	}
	budget := w.writeTimeout
	if budget <= 0 {
		budget = defaultStreamWriteTimeout
	}
	if !w.headerWritten {
		if err := w.writeHeaderLocked(budget); err != nil {
			return err
		}
	}
	chunk := append([]byte(nil), term...)
	writer := w.writer
	rc := w.rc
	return w.execWithDeadlineLocked(budget, func() error {
		if _, err := writer.Write(chunk); err != nil {
			return err
		}
		return rc.Flush()
	})
}

// ExecuteJSON 执行 Prepare → Settle → Start → JSON 摘要履约的完整链路。
func (o DigestFulfillmentOrchestrator) ExecuteJSON(ctx context.Context, request *http.Request, retry PaymentRetry, executor DigestJSONExecutor) (FulfillmentOutcome, error) {
	payment, err := o.Payments.Settle(ctx, request, retry)
	if err != nil {
		return FulfillmentOutcome{}, err
	}
	return o.FulfillJSON(ctx, request, payment, executor)
}

// FulfillJSON 在已确认付款的订单上执行 JSON 摘要履约。
// 绝不调用 StoreFulfillmentResult；仅提交 result_hash。
func (o DigestFulfillmentOrchestrator) FulfillJSON(ctx context.Context, request *http.Request, payment PaymentOrchestrationResult, executor DigestJSONExecutor) (FulfillmentOutcome, error) {
	outcome := FulfillmentOutcome{Payment: payment}
	if !payment.Confirmed() {
		outcome.FulfillmentPending = true
		return outcome, nil
	}
	if err := o.validateMode(); err != nil {
		return FulfillmentOutcome{}, err
	}
	if o.Fulfillment == nil || o.Results == nil || executor == nil || request == nil ||
		!validPaymentIdentifier(payment.Order.PaymentOrderID) || !validSHA256(payment.RequestBinding.RequestHash) {
		return FulfillmentOutcome{}, ErrFulfillmentExecutorInvalid
	}

	start, err := o.startFulfillment(ctx, payment)
	if err != nil {
		return FulfillmentOutcome{}, err
	}
	invocation := newDigestInvocation(start, payment)
	resultKey, err := o.buildResultKey(invocation.FulfillmentInvocation)
	if err != nil {
		return FulfillmentOutcome{}, err
	}
	invocation.ResultKey = resultKey
	if start.Reused {
		if start.ResultCacheKey != "" {
			return FulfillmentOutcome{}, &SDKError{Code: CodeFulfillmentModeMismatch, Retryable: false, Cause: ErrFulfillmentModeMismatch}
		}
		persistCtx, cancelPersist := o.detachedContext(ctx)
		defer cancelPersist()
		result, err := o.loadVerifiedResult(persistCtx, resultKey, start)
		if err != nil {
			return FulfillmentOutcome{}, err
		}
		return FulfillmentOutcome{Payment: payment, FulfillmentStatus: start.Status, Result: result, Reused: true}, nil
	}

	leaseCtrl, execCtx, stopLease, err := o.startLeaseManager(ctx, start)
	if err != nil {
		return FulfillmentOutcome{}, err
	}
	defer stopLease()

	loadCtx, cancelLoad := o.detachedContext(ctx)
	result, cached, err := o.loadResultForLease(loadCtx, leaseCtrl, resultKey, start)
	cancelLoad()
	if err != nil {
		if leaseCtrl.checkExpired() {
			return FulfillmentOutcome{}, leaseLostSDKError()
		}
		return FulfillmentOutcome{}, err
	}
	// 缓存读取使用独立超时上下文；若读取期间租约已到期，绝不启动 executor。
	if leaseCtrl.checkExpired() {
		return FulfillmentOutcome{}, leaseLostSDKError()
	}
	if !cached {
		execReq := request.WithContext(execCtx)
		result, err = executor(execCtx, invocation, execReq)
		if err != nil {
			if leaseCtrl.checkExpired() {
				return FulfillmentOutcome{}, leaseLostSDKError()
			}
			// 若新旧租约事务发生重叠，旧事务先行以 InvocationID 唯一约束将订单级 ResultKey 原子提交导致当前事务冲突回滚，
			// 在当前有效租约下先读取订单级 ResultKey：
			//   - 读取命中：复用已提交结果继续补交摘要，不作为业务失败登记；
			//   - 读取本身失败（如结果存储瞬时不可用）：停止续租并直接返回可重试恢复错误，不调用 FailFulfillment 误记业务失败或耗尽重试机会；
			//   - 明确返回 ErrFulfillmentResultNotFound（确认结果不存在）：才调用 FailFulfillment 登记业务失败。
			recCtx, cancelRec := o.detachedContext(ctx)
			recovered, recOK, recErr := o.loadOneCandidate(recCtx, resultKey)
			cancelRec()
			if recErr != nil {
				stopLease()
				if leaseCtrl.checkExpired() {
					return FulfillmentOutcome{}, leaseLostSDKError()
				}
				return FulfillmentOutcome{}, recErr
			}
			if !recOK {
				stopLease()
				failCtx, cancelFail := o.detachedContext(ctx)
				defer cancelFail()
				return FulfillmentOutcome{}, o.failExecution(failCtx, start, err)
			}
			result = recovered
		}
		result, err = normalizeFulfillmentResult(result)
		if err != nil {
			if leaseCtrl.checkExpired() {
				return FulfillmentOutcome{}, leaseLostSDKError()
			}
			stopLease()
			failCtx, cancelFail := o.detachedContext(ctx)
			defer cancelFail()
			return FulfillmentOutcome{}, o.failExecution(failCtx, start, err)
		}
		resultHash := fulfillmentBodyHash(result.Body)
		saveCtx, cancelSave := o.detachedContext(ctx)
		recoverable, saveErr := o.saveResultForLease(saveCtx, leaseCtrl, resultKey, start, result, resultHash)
		cancelSave()
		if saveErr != nil {
			var sdkErr *SDKError
			if errors.As(saveErr, &sdkErr) && sdkErr.Code == CodeFulfillmentLeaseLost {
				return FulfillmentOutcome{}, sdkErr
			}
			if leaseCtrl.checkExpired() {
				return FulfillmentOutcome{}, leaseLostSDKError()
			}
			stopLease()
			if recoverable {
				return FulfillmentOutcome{}, saveErr
			}
			failCtx, cancelFail := o.detachedContext(ctx)
			defer cancelFail()
			return FulfillmentOutcome{}, o.failExecution(failCtx, start, saveErr)
		}
	}

	// 停止续租协程以避免与 CompleteDigest 在服务端产生状态竞争，再校验确认租约仍在有效期内。
	stopLease()
	if leaseCtrl.checkExpired() {
		return FulfillmentOutcome{}, leaseLostSDKError()
	}

	resultHash := fulfillmentBodyHash(result.Body)
	completeCtx, cancelComplete := o.detachedContext(ctx)
	defer cancelComplete()
	completed, err := o.completeDigestWithRecovery(completeCtx, payment, start, resultHash)
	if err != nil {
		return FulfillmentOutcome{}, err
	}
	return FulfillmentOutcome{Payment: payment, FulfillmentStatus: completed.Status, Result: result}, nil
}

// ExecuteSSE 执行 Prepare → Settle → Start → SSE 摘要履约的完整链路。
// 在发起付款结算前即校验 writer（含 Unwrap 链）同时支持 SetWriteDeadline 与 Flush，避免对不支持流式控制能力的响应器误做结算。
func (o DigestFulfillmentOrchestrator) ExecuteSSE(ctx context.Context, writer http.ResponseWriter, request *http.Request, retry PaymentRetry, executor DigestSSEExecutor) (FulfillmentOutcome, error) {
	if _, err := ensureStreamSupport(writer); err != nil {
		return FulfillmentOutcome{}, err
	}
	payment, err := o.Payments.Settle(ctx, request, retry)
	if err != nil {
		return FulfillmentOutcome{}, err
	}
	return o.FulfillSSE(ctx, writer, request, payment, executor)
}

// FulfillSSE 在已确认付款的订单上执行 SSE 摘要履约：
//   - 开始前强制校验 ResponseWriter（含 Unwrap 链）同时支持 SetWriteDeadline 与 Flush；不支持时立即拒绝且不申请租约、不启动后台写协程
//   - 缓存读取后若租约已到期则立即中止，绝不写响应头或启动 executor
//   - 首包前写入 PAYMENT-RESPONSE 与 SSE 响应头并通过 ResponseController.Flush 立即刷新（带写超时与租约期限保护）
//   - 后台自动续租并由独立到期看门狗强制约束写入与执行上下文
//   - 本地先写租约 attempt 槽位再写 sha256 记录，使已落盘结果跨租约直接恢复补交且旧实例迟到落盘不覆盖新回放；成功调用 CompleteDigestFulfillment 后才写出正常结束标记
func (o DigestFulfillmentOrchestrator) FulfillSSE(ctx context.Context, writer http.ResponseWriter, request *http.Request, payment PaymentOrchestrationResult, executor DigestSSEExecutor) (FulfillmentOutcome, error) {
	outcome := FulfillmentOutcome{Payment: payment}
	if !payment.Confirmed() {
		outcome.FulfillmentPending = true
		return outcome, nil
	}
	if err := o.validateMode(); err != nil {
		return FulfillmentOutcome{}, err
	}
	if o.Fulfillment == nil || o.Results == nil || writer == nil || executor == nil || request == nil ||
		!validPaymentIdentifier(payment.Order.PaymentOrderID) || !validSHA256(payment.RequestBinding.RequestHash) {
		return FulfillmentOutcome{}, ErrFulfillmentExecutorInvalid
	}
	rc, err := ensureStreamSupport(writer)
	if err != nil {
		return FulfillmentOutcome{}, err
	}
	terminator, err := o.sseTerminator()
	if err != nil {
		return FulfillmentOutcome{}, err
	}

	start, err := o.startFulfillment(ctx, payment)
	if err != nil {
		return FulfillmentOutcome{}, err
	}
	invocation := newDigestInvocation(start, payment)
	resultKey, err := o.buildResultKey(invocation.FulfillmentInvocation)
	if err != nil {
		return FulfillmentOutcome{}, err
	}
	invocation.ResultKey = resultKey
	if start.Reused {
		if start.ResultCacheKey != "" {
			return FulfillmentOutcome{}, &SDKError{Code: CodeFulfillmentModeMismatch, Retryable: false, Cause: ErrFulfillmentModeMismatch}
		}
		loadCtx, cancelLoad := o.detachedContext(ctx)
		result, err := o.loadVerifiedResult(loadCtx, resultKey, start)
		cancelLoad()
		if err != nil {
			return FulfillmentOutcome{}, err
		}
		deliveryErr := replaySSEResult(writer, rc, payment.Settlement.PaymentResponse, result, o.streamWriteTimeout())
		return FulfillmentOutcome{
			Payment:           payment,
			FulfillmentStatus: start.Status,
			Result:            result,
			Reused:            true,
			DeliveryError:     deliveryErr,
		}, nil
	}

	leaseCtrl, execCtx, stopLease, err := o.startLeaseManager(ctx, start)
	if err != nil {
		return FulfillmentOutcome{}, err
	}
	defer stopLease()

	loadCtx, cancelLoad := o.detachedContext(ctx)
	cachedResult, ok, err := o.loadResultForLease(loadCtx, leaseCtrl, resultKey, start)
	cancelLoad()
	if err != nil {
		if leaseCtrl.checkExpired() {
			return FulfillmentOutcome{}, leaseLostSDKError()
		}
		return FulfillmentOutcome{}, err
	}
	if leaseCtrl.checkExpired() {
		return FulfillmentOutcome{}, leaseLostSDKError()
	}
	if ok {
		stopLease()
		if leaseCtrl.checkExpired() {
			return FulfillmentOutcome{}, leaseLostSDKError()
		}
		resultHash := fulfillmentBodyHash(cachedResult.Body)
		completeCtx, cancelComplete := o.detachedContext(ctx)
		completed, err := o.completeDigestWithRecovery(completeCtx, payment, start, resultHash)
		cancelComplete()
		if err != nil {
			return FulfillmentOutcome{}, err
		}
		deliveryErr := replaySSEResult(writer, rc, payment.Settlement.PaymentResponse, cachedResult, o.streamWriteTimeout())
		return FulfillmentOutcome{
			Payment:           payment,
			FulfillmentStatus: completed.Status,
			Result:            cachedResult,
			DeliveryError:     deliveryErr,
		}, nil
	}

	stream := newDigestStreamWriter(writer, rc, payment.Settlement.PaymentResponse, leaseCtrl, o.streamWriteTimeout(), terminator)
	// 在首事件前写入 PAYMENT-RESPONSE 与 SSE 响应头并 Flush，确保流结束前客户端可读。
	stream.WriteHeader(http.StatusOK)
	if leaseCtrl.checkExpired() {
		return FulfillmentOutcome{}, leaseLostSDKError()
	}

	execReq := request.WithContext(execCtx)
	execErr := executor(execCtx, invocation, execReq, stream)
	if execErr != nil || stream.isAbortedByLease() {
		if leaseCtrl.checkExpired() || stream.isAbortedByLease() {
			return FulfillmentOutcome{}, leaseLostSDKError()
		}
		stopLease()
		failCtx, cancelFail := o.detachedContext(ctx)
		defer cancelFail()
		return FulfillmentOutcome{}, o.failExecution(failCtx, start, execErr)
	}

	rawResult, resultHash, finalTerm, err := stream.seal()
	if err != nil {
		if errors.Is(err, ErrFulfillmentLeaseLost) || leaseCtrl.checkExpired() {
			return FulfillmentOutcome{}, leaseLostSDKError()
		}
		stopLease()
		failCtx, cancelFail := o.detachedContext(ctx)
		defer cancelFail()
		return FulfillmentOutcome{}, o.failExecution(failCtx, start, err)
	}
	result, err := normalizeFulfillmentResult(rawResult)
	if err != nil {
		if leaseCtrl.checkExpired() {
			return FulfillmentOutcome{}, leaseLostSDKError()
		}
		stopLease()
		failCtx, cancelFail := o.detachedContext(ctx)
		defer cancelFail()
		return FulfillmentOutcome{}, o.failExecution(failCtx, start, err)
	}

	saveCtx, cancelSave := o.detachedContext(ctx)
	recoverable, saveErr := o.saveResultForLease(saveCtx, leaseCtrl, resultKey, start, result, resultHash)
	cancelSave()
	if saveErr != nil {
		var sdkErr *SDKError
		if errors.As(saveErr, &sdkErr) && sdkErr.Code == CodeFulfillmentLeaseLost {
			return FulfillmentOutcome{}, sdkErr
		}
		if leaseCtrl.checkExpired() {
			return FulfillmentOutcome{}, leaseLostSDKError()
		}
		stopLease()
		if recoverable {
			return FulfillmentOutcome{}, saveErr
		}
		failCtx, cancelFail := o.detachedContext(ctx)
		defer cancelFail()
		return FulfillmentOutcome{}, o.failExecution(failCtx, start, saveErr)
	}

	stopLease()
	if leaseCtrl.checkExpired() {
		return FulfillmentOutcome{}, leaseLostSDKError()
	}

	completeCtx, cancelComplete := o.detachedContext(ctx)
	completed, err := o.completeDigestWithRecovery(completeCtx, payment, start, resultHash)
	cancelComplete()
	if err != nil {
		return FulfillmentOutcome{}, err
	}

	// 仅在摘要完成成功之后才向客户端写出正常结束标记。
	deliveryErr := stream.writeTerminator(finalTerm)
	return FulfillmentOutcome{
		Payment:           payment,
		FulfillmentStatus: completed.Status,
		Result:            result,
		DeliveryError:     deliveryErr,
	}, nil
}

func (o DigestFulfillmentOrchestrator) validateMode() error {
	if strings.TrimSpace(o.FulfillmentMode) != FulfillmentModeDigest {
		return &SDKError{Code: CodeFulfillmentModeMismatch, Retryable: false, Cause: ErrFulfillmentModeMismatch}
	}
	return nil
}

func (o DigestFulfillmentOrchestrator) sseTerminator() ([]byte, error) {
	if len(o.SSETerminator) == 0 {
		return []byte(DefaultSSETerminator), nil
	}
	if len(o.SSETerminator) > maxFulfillmentResultBytes {
		return nil, ErrFulfillmentResultTooLarge
	}
	return append([]byte(nil), o.SSETerminator...), nil
}

func (o DigestFulfillmentOrchestrator) streamWriteTimeout() time.Duration {
	if o.StreamWriteTimeout > 0 {
		return o.StreamWriteTimeout
	}
	return defaultStreamWriteTimeout
}

func (o DigestFulfillmentOrchestrator) now() time.Time {
	if o.Clock != nil {
		return o.Clock()
	}
	return time.Now()
}

func (o DigestFulfillmentOrchestrator) detachedContext(ctx context.Context) (context.Context, context.CancelFunc) {
	timeout := o.PersistenceTimeout
	if timeout <= 0 {
		timeout = defaultPersistenceTimeout
	}
	return context.WithTimeout(context.WithoutCancel(ctx), timeout)
}

func (o DigestFulfillmentOrchestrator) startFulfillment(ctx context.Context, payment PaymentOrchestrationResult) (FulfillmentStartResult, error) {
	idemKey, err := newFulfillmentAttemptIdempotencyKey("start", payment.Order.PaymentOrderID)
	if err != nil {
		return FulfillmentStartResult{}, err
	}
	return o.Fulfillment.StartFulfillment(ctx, StartFulfillmentInput{
		PaymentOrderID: payment.Order.PaymentOrderID,
		RequestHash:    payment.RequestBinding.RequestHash,
		IdempotencyKey: idemKey,
	})
}

func (o DigestFulfillmentOrchestrator) buildResultKey(invocation FulfillmentInvocation) (string, error) {
	if o.ResultKey != nil {
		key, err := o.ResultKey(invocation)
		if err != nil || !validResultCacheKey(key) {
			return "", ErrFulfillmentResultInvalid
		}
		return key, nil
	}
	key := "digest-result://" + invocation.PaymentOrderID
	if !validResultCacheKey(key) {
		return "", ErrFulfillmentResultInvalid
	}
	return key, nil
}

func digestHashStorageKey(baseKey, resultHash string) string {
	candidate := baseKey + "/sha256/" + resultHash
	if validResultCacheKey(candidate) {
		return candidate
	}
	return "digest-sha256://" + fulfillmentBodyHash([]byte(baseKey)) + "/" + resultHash
}

func digestAttemptStorageKeyByIndex(baseKey string, attempt int) string {
	candidate := fmt.Sprintf("%s/attempt/%d", baseKey, attempt)
	if validResultCacheKey(candidate) {
		return candidate
	}
	return fmt.Sprintf("digest-attempt://%s/%d", fulfillmentBodyHash([]byte(baseKey)), attempt)
}

func digestVersionStorageKey(baseKey string, version int64) string {
	candidate := fmt.Sprintf("%s/version/%d", baseKey, version)
	if validResultCacheKey(candidate) {
		return candidate
	}
	return fmt.Sprintf("digest-version://%s/%d", fulfillmentBodyHash([]byte(baseKey)), version)
}

func digestAttemptStorageKey(baseKey string, start FulfillmentStartResult) string {
	if start.AttemptCount >= 1 {
		return digestAttemptStorageKeyByIndex(baseKey, start.AttemptCount)
	}
	if start.LeaseVersion >= 1 {
		return digestVersionStorageKey(baseKey, start.LeaseVersion)
	}
	return digestAttemptStorageKeyByIndex(baseKey, 0)
}

// saveResultForLease 持久化当前租约回放槽位与摘要索引。
// 第一个返回值 recoverable 表示是否已有可恢复结果存在（或因读取故障无法排除已存在）：
// 当 recoverable 为 true 时，调用方不得调用 FailFulfillment 将订单误标为业务失败。
func (o DigestFulfillmentOrchestrator) saveResultForLease(
	ctx context.Context,
	leaseCtrl *leaseController,
	baseKey string,
	start FulfillmentStartResult,
	result FulfillmentResult,
	resultHash string,
) (bool, error) {
	// 1. 先检查业务执行器是否已在本地事务中按 InvocationID 订单级唯一/排他约束将结果原子写入 ResultKey（baseKey）：
	//    - 若读取本身失败，无法排除 baseKey 已提交，直接按可重试恢复错误返回，禁止调用 FailFulfillment；
	//    - 若已写入 baseKey，跳过落盘等待，先核验租约仍在有效期内再补齐槽位与摘要索引；
	//    - 若确认 baseKey 不存在（常规 SDK 托管持久化路径），则写入当前租约独占的 attempt/<n> 槽位。
	attemptKey := digestAttemptStorageKey(baseKey, start)
	baseRes, baseOK, baseLoadErr := o.loadOneCandidate(ctx, baseKey)
	if baseLoadErr != nil {
		return true, baseLoadErr
	}
	alreadyInBase := false
	if baseOK {
		if fulfillmentBodyHash(baseRes.Body) != resultHash {
			return true, &SDKError{Code: CodeFulfillmentResultConflict, Retryable: false, Cause: ErrFulfillmentResultConflict}
		}
		alreadyInBase = true
	}
	if !alreadyInBase {
		if err := o.Results.Save(ctx, attemptKey, result); err != nil {
			if errors.Is(err, ErrFulfillmentResultConflict) {
				if _, verifyErr := o.loadVerifiedByExactKey(ctx, attemptKey, resultHash); verifyErr != nil {
					return true, verifyErr
				}
			} else {
				return false, err
			}
		}
	}
	// 2. 检查确认租约期限；若已过期则立即中止，不提交过期摘要，已持久化的记录交由后续租约恢复。
	if leaseCtrl != nil && leaseCtrl.checkExpired() {
		return true, leaseLostSDKError()
	}
	if alreadyInBase {
		if err := o.Results.Save(ctx, attemptKey, result); err != nil && !errors.Is(err, ErrFulfillmentResultConflict) {
			return true, &SDKError{Code: CodeFulfillmentResultInvalid, Retryable: true, Cause: err}
		}
		if leaseCtrl != nil && leaseCtrl.checkExpired() {
			return true, leaseLostSDKError()
		}
	}
	// 3. 租约仍在有效期内时，再写入不可变内容寻址记录（sha256/<result_hash>），供订单 SUCCEEDED 后按权威 ResultHash O(1) 精确回放。
	hashKey := digestHashStorageKey(baseKey, resultHash)
	if err := o.Results.Save(ctx, hashKey, result); err != nil {
		if errors.Is(err, ErrFulfillmentResultConflict) {
			if _, verifyErr := o.loadVerifiedByExactKey(ctx, hashKey, resultHash); verifyErr != nil {
				return true, verifyErr
			}
		} else {
			return true, &SDKError{Code: CodeFulfillmentResultInvalid, Retryable: true, Cause: err}
		}
	}
	return true, nil
}

func (o DigestFulfillmentOrchestrator) loadResultForLease(ctx context.Context, leaseCtrl *leaseController, baseKey string, start FulfillmentStartResult) (FulfillmentResult, bool, error) {
	finalizeCandidate := func(res FulfillmentResult) (FulfillmentResult, bool, error) {
		if leaseCtrl != nil && leaseCtrl.checkExpired() {
			return FulfillmentResult{}, false, leaseLostSDKError()
		}
		if err := o.ensureHashRecordSaved(ctx, baseKey, res); err != nil {
			return FulfillmentResult{}, false, err
		}
		return res, true, nil
	}

	if start.AttemptCount >= 1 {
		minAttempt := start.AttemptCount - maxDigestAttemptLookback
		if minAttempt < 1 {
			minAttempt = 1
		}
		for attempt := start.AttemptCount; attempt >= minAttempt; attempt-- {
			if leaseCtrl != nil && leaseCtrl.checkExpired() {
				return FulfillmentResult{}, false, leaseLostSDKError()
			}
			attemptKey := digestAttemptStorageKeyByIndex(baseKey, attempt)
			res, ok, err := o.loadOneCandidate(ctx, attemptKey)
			if err != nil {
				return FulfillmentResult{}, false, err
			}
			if ok {
				return finalizeCandidate(res)
			}
		}
	} else if start.LeaseVersion >= 1 {
		minVer := start.LeaseVersion - int64(maxDigestAttemptLookback)
		if minVer < 1 {
			minVer = 1
		}
		for ver := start.LeaseVersion; ver >= minVer; ver-- {
			if leaseCtrl != nil && leaseCtrl.checkExpired() {
				return FulfillmentResult{}, false, leaseLostSDKError()
			}
			verKey := digestVersionStorageKey(baseKey, ver)
			res, ok, err := o.loadOneCandidate(ctx, verKey)
			if err != nil {
				return FulfillmentResult{}, false, err
			}
			if ok {
				return finalizeCandidate(res)
			}
		}
	} else {
		if leaseCtrl != nil && leaseCtrl.checkExpired() {
			return FulfillmentResult{}, false, leaseLostSDKError()
		}
		attemptKey := digestAttemptStorageKeyByIndex(baseKey, 0)
		res, ok, err := o.loadOneCandidate(ctx, attemptKey)
		if err != nil {
			return FulfillmentResult{}, false, err
		}
		if ok {
			return finalizeCandidate(res)
		}
	}

	// 支持业务层在本地事务中按订单级 ResultKey（baseKey）将副作用与结果原子提交后的直接恢复。
	if leaseCtrl != nil && leaseCtrl.checkExpired() {
		return FulfillmentResult{}, false, leaseLostSDKError()
	}
	res, ok, err := o.loadOneCandidate(ctx, baseKey)
	if err != nil || !ok {
		return FulfillmentResult{}, false, err
	}
	return finalizeCandidate(res)
}

func (o DigestFulfillmentOrchestrator) loadOneCandidate(ctx context.Context, key string) (FulfillmentResult, bool, error) {
	result, err := o.Results.Load(ctx, key)
	if errors.Is(err, ErrFulfillmentResultNotFound) {
		return FulfillmentResult{}, false, nil
	}
	if err != nil {
		return FulfillmentResult{}, false, &SDKError{Code: CodeFulfillmentResultInvalid, Retryable: true, Cause: err}
	}
	result, err = normalizeFulfillmentResult(result)
	if err != nil {
		return FulfillmentResult{}, false, &SDKError{Code: CodeFulfillmentResultInvalid, Retryable: false, Cause: err}
	}
	return result, true, nil
}

func (o DigestFulfillmentOrchestrator) ensureHashRecordSaved(ctx context.Context, baseKey string, res FulfillmentResult) error {
	rHash := fulfillmentBodyHash(res.Body)
	hashKey := digestHashStorageKey(baseKey, rHash)
	if _, err := o.loadVerifiedByExactKey(ctx, hashKey, rHash); err == nil {
		return nil
	}
	if err := o.Results.Save(ctx, hashKey, res); err != nil && !errors.Is(err, ErrFulfillmentResultConflict) {
		return &SDKError{Code: CodeFulfillmentResultInvalid, Retryable: true, Cause: err}
	}
	return nil
}

func (o DigestFulfillmentOrchestrator) loadVerifiedResult(ctx context.Context, baseKey string, start FulfillmentStartResult) (FulfillmentResult, error) {
	expectedHash := start.ResultHash
	hashKey := digestHashStorageKey(baseKey, expectedHash)
	res, err := o.loadVerifiedByExactKey(ctx, hashKey, expectedHash)
	if err == nil {
		return res, nil
	}
	var sdkErr *SDKError
	if !errors.As(err, &sdkErr) || sdkErr.Code != CodeFulfillmentResultMissing {
		return FulfillmentResult{}, err
	}
	// 若仅写了 attempt 槽位即由跨租约探测收敛为 SUCCEEDED，回退扫描 attempt 槽位并严格核验 expectedHash。
	if start.AttemptCount >= 1 {
		minAttempt := start.AttemptCount - maxDigestAttemptLookback
		if minAttempt < 1 {
			minAttempt = 1
		}
		for attempt := start.AttemptCount; attempt >= minAttempt; attempt-- {
			attemptKey := digestAttemptStorageKeyByIndex(baseKey, attempt)
			cand, ok, loadErr := o.loadOneCandidate(ctx, attemptKey)
			if loadErr != nil {
				return FulfillmentResult{}, loadErr
			}
			if ok && fulfillmentBodyHash(cand.Body) == expectedHash {
				return cand, nil
			}
		}
	}
	// 兼容调用方按 baseKey 直接预置结果的场景，仍严格核验 expectedHash。
	return o.loadVerifiedByExactKey(ctx, baseKey, expectedHash)
}

func (o DigestFulfillmentOrchestrator) loadVerifiedByExactKey(ctx context.Context, key, expectedHash string) (FulfillmentResult, error) {
	result, err := o.Results.Load(ctx, key)
	if errors.Is(err, ErrFulfillmentResultNotFound) {
		return FulfillmentResult{}, &SDKError{Code: CodeFulfillmentResultMissing, Retryable: false, Cause: err}
	}
	if err != nil {
		return FulfillmentResult{}, &SDKError{Code: CodeFulfillmentResultInvalid, Retryable: true, Cause: err}
	}
	result, err = normalizeFulfillmentResult(result)
	if err != nil || fulfillmentBodyHash(result.Body) != expectedHash {
		return FulfillmentResult{}, &SDKError{Code: CodeFulfillmentResultInvalid, Retryable: false, Cause: ErrFulfillmentResultInvalid}
	}
	return result, nil
}

func (o DigestFulfillmentOrchestrator) completeDigestWithRecovery(
	ctx context.Context,
	payment PaymentOrchestrationResult,
	start FulfillmentStartResult,
	resultHash string,
) (CompletedDigestFulfillment, error) {
	completed, err := o.Fulfillment.CompleteDigestFulfillment(ctx, CompleteDigestFulfillmentInput{
		PaymentOrderID: start.PaymentOrderID,
		LeaseToken:     start.LeaseToken,
		ResultHash:     resultHash,
		// 绑定当前 lease_token 与 result_hash：同一租约重试严格幂等，跨租约补交生成新键避免 IDEMPOTENCY_KEY_REUSED。
		IdempotencyKey: fulfillmentIdempotencyKey("complete_digest", start.PaymentOrderID, start.LeaseToken, resultHash),
	})
	if err == nil {
		return completed, nil
	}
	var sdkErr *SDKError
	if errors.As(err, &sdkErr) {
		switch sdkErr.Code {
		case CodeFulfillmentModeMismatch, CodeFulfillmentResultConflict, CodeFulfillmentLeaseLost:
			return CompletedDigestFulfillment{}, sdkErr
		}
	}
	// 回写失败或响应丢失时用全新幂等键探查终态：
	//   - 若服务端已按相同摘要 SUCCEEDED，直接收敛成功；
	//   - 若原租约刚过期且本次探查恰好签发了新租约，立即用新租约补交已持久化的摘要，避免空占新租约阻塞重试。
	probe, probeErr := o.startFulfillment(ctx, payment)
	if probeErr == nil {
		if probe.Reused {
			if probe.ResultCacheKey != "" {
				return CompletedDigestFulfillment{}, &SDKError{Code: CodeFulfillmentModeMismatch, Retryable: false, Cause: ErrFulfillmentModeMismatch}
			}
			if probe.ResultHash == resultHash {
				return CompletedDigestFulfillment{
					PaymentOrderID: probe.PaymentOrderID,
					Status:         probe.Status,
					ResultHash:     probe.ResultHash,
					FinishedAt:     probe.FinishedAt,
				}, nil
			}
			return CompletedDigestFulfillment{}, &SDKError{Code: CodeFulfillmentResultConflict, Retryable: false, Cause: ErrFulfillmentResultConflict}
		}
		if probe.LeaseToken != "" && probe.LeaseExpiresAt.After(o.now()) {
			recompleted, retryErr := o.Fulfillment.CompleteDigestFulfillment(ctx, CompleteDigestFulfillmentInput{
				PaymentOrderID: probe.PaymentOrderID,
				LeaseToken:     probe.LeaseToken,
				ResultHash:     resultHash,
				IdempotencyKey: fulfillmentIdempotencyKey("complete_digest", probe.PaymentOrderID, probe.LeaseToken, resultHash),
			})
			if retryErr == nil {
				return recompleted, nil
			}
		}
	}
	return CompletedDigestFulfillment{}, completionPendingError(err)
}

type leaseController struct {
	clock      func() time.Time
	mu         sync.Mutex
	expiresAt  time.Time
	lost       bool
	cancelExec context.CancelFunc
	updatedCh  chan struct{}
}

func (c *leaseController) checkExpired() bool {
	c.mu.Lock()
	if c.lost {
		c.mu.Unlock()
		return true
	}
	if c.expiresAt.IsZero() || !c.expiresAt.After(c.clock()) {
		c.lost = true
		cancel := c.cancelExec
		c.mu.Unlock()
		if cancel != nil {
			cancel()
		}
		return true
	}
	c.mu.Unlock()
	return false
}

func (c *leaseController) markLost() {
	c.mu.Lock()
	if c.lost {
		c.mu.Unlock()
		return
	}
	c.lost = true
	cancel := c.cancelExec
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (c *leaseController) remaining() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.lost || c.expiresAt.IsZero() {
		return 0
	}
	return c.expiresAt.Sub(c.clock())
}

func (c *leaseController) updateExpiresAt(next time.Time) bool {
	c.mu.Lock()
	if c.lost || next.IsZero() || !next.After(c.clock()) {
		c.mu.Unlock()
		c.checkExpired()
		return false
	}
	if next.After(c.expiresAt) {
		c.expiresAt = next
	}
	c.mu.Unlock()
	select {
	case c.updatedCh <- struct{}{}:
	default:
	}
	return true
}

func (o DigestFulfillmentOrchestrator) startLeaseManager(ctx context.Context, start FulfillmentStartResult) (*leaseController, context.Context, func(), error) {
	if start.LeaseExpiresAt.IsZero() {
		return nil, nil, nil, ErrPaymentOrderClientInvalid
	}
	if !start.LeaseExpiresAt.After(o.now()) {
		return nil, nil, nil, leaseLostSDKError()
	}

	execCtx, cancelExec := context.WithCancel(context.WithoutCancel(ctx))
	ctrl := &leaseController{
		clock:      o.now,
		expiresAt:  start.LeaseExpiresAt,
		cancelExec: cancelExec,
		updatedCh:  make(chan struct{}, 1),
	}

	stopCh := make(chan struct{})
	renewCtx, cancelRenew := context.WithCancel(execCtx)

	// 独立到期看门狗：即使续租请求卡死或持续返回可重试错误，也会在最近一次确认的 expires_at 到达时立即取消执行并禁止写入。
	watchdogDone := make(chan struct{})
	go func() {
		defer close(watchdogDone)
		initial := ctrl.remaining()
		if initial <= 0 {
			ctrl.markLost()
			return
		}
		timer := time.NewTimer(initial)
		defer timer.Stop()
		for {
			select {
			case <-stopCh:
				return
			case <-execCtx.Done():
				return
			case <-ctrl.updatedCh:
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				rem := ctrl.remaining()
				if rem <= 0 {
					ctrl.markLost()
					return
				}
				timer.Reset(rem)
			case <-timer.C:
				if ctrl.checkExpired() {
					return
				}
				rem := ctrl.remaining()
				if rem <= 0 {
					ctrl.markLost()
					return
				}
				timer.Reset(rem)
			}
		}
	}()

	renewDone := make(chan struct{})
	if start.LeaseVersion >= 1 {
		go func() {
			defer close(renewDone)
			version := start.LeaseVersion
			wait := o.nextRenewDelay(ctrl.remaining(), false)
			if wait <= 0 {
				return
			}
			timer := time.NewTimer(wait)
			defer timer.Stop()
			for {
				select {
				case <-stopCh:
					return
				case <-renewCtx.Done():
					return
				case <-timer.C:
					if ctrl.checkExpired() {
						return
					}
					rem := ctrl.remaining()
					if rem <= 0 {
						ctrl.markLost()
						return
					}
					callCtx, cancelCall := context.WithTimeout(renewCtx, rem)
					renewed, err := o.Fulfillment.RenewFulfillmentLease(callCtx, RenewFulfillmentLeaseInput{
						PaymentOrderID: start.PaymentOrderID,
						LeaseToken:     start.LeaseToken,
						LeaseVersion:   version,
						IdempotencyKey: fulfillmentIdempotencyKey("renew", start.PaymentOrderID, start.LeaseToken, strconv.FormatInt(version, 10)),
					})
					cancelCall()
					if err != nil {
						if renewCtx.Err() != nil || ctrl.checkExpired() {
							return
						}
						var sdkErr *SDKError
						if errors.As(err, &sdkErr) && (sdkErr.Code == CodeFulfillmentLeaseLost || !sdkErr.Retryable) {
							ctrl.markLost()
							return
						}
						nextWait := o.nextRenewDelay(ctrl.remaining(), true)
						if nextWait <= 0 {
							ctrl.markLost()
							return
						}
						timer.Reset(nextWait)
						continue
					}
					if !ctrl.updateExpiresAt(renewed.LeaseExpiresAt) {
						return
					}
					version = renewed.LeaseVersion
					nextWait := o.nextRenewDelay(ctrl.remaining(), false)
					if nextWait <= 0 {
						return
					}
					timer.Reset(nextWait)
				}
			}
		}()
	} else {
		close(renewDone)
	}

	var once sync.Once
	stop := func() {
		once.Do(func() {
			close(stopCh)
			cancelRenew()
			cancelExec()
			<-watchdogDone
			<-renewDone
		})
	}
	return ctrl, execCtx, stop, nil
}

func (o DigestFulfillmentOrchestrator) nextRenewDelay(remaining time.Duration, retrying bool) time.Duration {
	if remaining <= 0 {
		return 0
	}
	if o.RenewInterval > 0 {
		if o.RenewInterval < remaining {
			return o.RenewInterval
		}
		half := remaining / 2
		if half <= 0 {
			return time.Millisecond
		}
		return half
	}
	divisor := time.Duration(2)
	if retrying {
		divisor = 3
	}
	delay := remaining / divisor
	if delay < defaultMinRenewInterval {
		if remaining <= defaultMinRenewInterval {
			half := remaining / 2
			if half <= 0 {
				return time.Millisecond
			}
			return half
		}
		delay = defaultMinRenewInterval
	}
	return delay
}

func (o DigestFulfillmentOrchestrator) failExecution(ctx context.Context, start FulfillmentStartResult, cause error) error {
	failure := fulfillmentFailureFrom(cause)
	_, failErr := o.Fulfillment.FailFulfillment(ctx, FailFulfillmentInput{
		PaymentOrderID: start.PaymentOrderID,
		LeaseToken:     start.LeaseToken,
		FailureCode:    failure.Code,
		FailureReason:  failure.Reason,
		Retryable:      failure.Retryable,
		IdempotencyKey: fulfillmentIdempotencyKey("fail", start.PaymentOrderID, start.LeaseToken, failure.Code, failure.Reason, strconv.FormatBool(failure.Retryable)),
	})
	if failErr != nil {
		return completionPendingError(fmt.Errorf("%w: %v", cause, failErr))
	}
	return &SDKError{Code: CodeFulfillmentRejected, Retryable: failure.Retryable, Cause: cause}
}

func newDigestInvocation(start FulfillmentStartResult, payment PaymentOrchestrationResult) DigestFulfillmentInvocation {
	return DigestFulfillmentInvocation{
		FulfillmentInvocation: FulfillmentInvocation{
			PaymentOrderID:    start.PaymentOrderID,
			PaymentIdentifier: start.PaymentIdentifier,
			InvocationID:      start.InvocationID,
			RequestHash:       start.RequestHash,
			AttemptCount:      start.AttemptCount,
		},
		PaymentResponse: payment.Settlement.PaymentResponse,
		LeaseExpiresAt:  start.LeaseExpiresAt,
		LeaseVersion:    start.LeaseVersion,
	}
}

func replaySSEResult(writer http.ResponseWriter, rc *http.ResponseController, paymentResponse string, result FulfillmentResult, writeTimeout time.Duration) error {
	replayWriter := newDigestStreamWriter(writer, rc, paymentResponse, nil, writeTimeout, []byte(DefaultSSETerminator))
	replayWriter.mu.Lock()
	defer replayWriter.mu.Unlock()
	for k, vals := range result.Header {
		for _, v := range vals {
			replayWriter.header.Add(k, v)
		}
	}
	status := result.StatusCode
	if status == 0 {
		status = http.StatusOK
	}
	replayWriter.statusCode = status
	budget := replayWriter.writeTimeout
	if err := replayWriter.writeHeaderLocked(budget); err != nil {
		return err
	}
	if len(result.Body) == 0 {
		return nil
	}
	bodyCopy := append([]byte(nil), result.Body...)
	rawWriter := replayWriter.writer
	replayRC := replayWriter.rc
	return replayWriter.execWithDeadlineLocked(budget, func() error {
		if _, err := rawWriter.Write(bodyCopy); err != nil {
			return err
		}
		return replayRC.Flush()
	})
}

func newFulfillmentAttemptIdempotencyKey(action, paymentOrderID string) (string, error) {
	var entropy [16]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		return "", fmt.Errorf("%w: %v", ErrPaymentOrderClientInvalid, err)
	}
	canonical := action + "\x00" + paymentOrderID + "\x00" + hex.EncodeToString(entropy[:])
	digest := sha256.Sum256([]byte(canonical))
	return "fulfillment_" + action + "_" + hex.EncodeToString(digest[:]), nil
}

func leaseLostSDKError() *SDKError {
	return &SDKError{Code: CodeFulfillmentLeaseLost, Retryable: true, Cause: ErrFulfillmentLeaseLost}
}

func containsAcrossBoundary(prev, next, needle []byte) bool {
	if len(needle) == 0 {
		return false
	}
	if bytes.Contains(next, needle) {
		return true
	}
	if len(needle) == 1 || len(prev) == 0 || len(next) == 0 {
		return false
	}
	tailLen := len(needle) - 1
	if tailLen > len(prev) {
		tailLen = len(prev)
	}
	headLen := len(needle) - 1
	if headLen > len(next) {
		headLen = len(next)
	}
	span := make([]byte, 0, tailLen+headLen)
	span = append(span, prev[len(prev)-tailLen:]...)
	span = append(span, next[:headLen]...)
	return bytes.Contains(span, needle)
}
