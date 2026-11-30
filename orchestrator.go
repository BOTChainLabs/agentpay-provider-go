package agentpayprovider

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
)

const paymentExecutionHeader = "X-AgentAuth-Payment-Execution"
const claimReceiptHeader = "X-AgentAuth-Claim-Receipt"

func agentAuthFromRequest(r *http.Request) (*AgentAuthMetadata, error) {
	executions, receipts := r.Header.Values(paymentExecutionHeader), r.Header.Values(claimReceiptHeader)
	if len(executions) == 0 && len(receipts) == 0 {
		return nil, nil // 未开启 Auth 的现有服务保持原流程。
	}
	if len(executions) != 1 || len(receipts) != 1 || strings.TrimSpace(executions[0]) == "" || strings.TrimSpace(receipts[0]) == "" || len(executions[0]) > 64 || len(receipts[0]) > 48<<10 {
		return nil, ErrAgentAuthMetadataInvalid
	}
	metadata := &AgentAuthMetadata{PaymentExecutionID: executions[0], ClaimReceipt: receipts[0]}
	if !validAgentAuth(metadata) {
		return nil, ErrAgentAuthMetadataInvalid
	}
	return metadata, nil
}

// PaymentIdentifierResolver 允许 Provider 将自己的稳定业务调用标识传入订单。
// 默认实现由规范化 PaymentPayload 推导，保证同一付款重试不会创建第二张订单。
type PaymentIdentifierResolver func(PaymentRetry) (string, error)

// FrozenSettlement 是已建单（或已签发报价）冻结的 Bind 版本源。
type FrozenSettlement struct {
	ServiceID     string
	ConfigVersion int
	ResourceURL   string
	// RequestHash 若非空，Settle 会要求重算摘要与之相同。
	RequestHash string
}

// FrozenSettlementSource 在报价不可读时，按报价引用 / 支付身份取回冻结条款。
//
// TODO(dev-B, wait-X402-04): replace test fake with AgentPay order/quote snapshot recovery API.
// 当前服务端 Prepare 先按入参 config_version LoadActiveServiceVersion，再按 payment_identifier 找单；
// 若客户端用换版后的 Runtime Config 重算 request_hash，会与原订单不一致。跨进程「报价丢失 + 换版」
// 恢复必须由此接口（或服务端先按身份加载订单快照）提供 vN 冻结版本，不能回退到当前 Runtime Config。
type FrozenSettlementSource interface {
	LookupFrozenSettlement(ctx context.Context, quoteID, paymentIdentifier string) (FrozenSettlement, error)
}

// PaymentOrchestrator 只完成 B5.2 中可独立交付的 Prepare → Settle 编排。
// 它刻意不接收业务 Handler：没有 B6 fulfillment lease 时，任何“PAID 后直接执行”
// 的便利 API 都会绕开履约并发控制，因而是不安全的。
type PaymentOrchestrator struct {
	Configs RuntimeConfigLoader
	Orders  PaymentOrderClient
	// Quotes 可选。动态报价 Settle 时作为 service_id / config_version / 资源 URL 的冻结来源；
	// 固定价路径可为 nil。
	Quotes QuoteClient
	// FrozenSettlements 可选。报价不可读时用于取回已建单冻结版本（等 X402-04）。
	FrozenSettlements FrozenSettlementSource
	RequestBinder     RequestBinder
	PaymentIdentifier PaymentIdentifierResolver
}

type PaymentOrchestrationResult struct {
	State          SettlementState
	Order          PreparedPaymentOrder
	Settlement     SettlementResult
	RequestBinding RequestBinding
	QuoteID        string
}

type settlementVersion struct {
	ServiceID     string
	ConfigVersion int
	ResourceURL   string
	Quote         *AuthoritativeQuote
	Frozen        *FrozenSettlement
}

// Settle 处理一份已由 B5.1 解析过的 PAYMENT-SIGNATURE。调用方只能在返回
// SettlementConfirmed 后进入 B6 StartFulfillment。没有 lease 的 PREPARED /
// SETTLING 订单必须停止；已 PAID 的订单则读取已确认的结算事实后进入履约，绝不
// 再次申请 lease 或调用 :settle。
//
// 版本源规则（X402-06）：
//   - 请求带有效报价引用且报价可读 → Bind / Prepare 使用报价冻结版本；
//   - 报价不可读 → 必须经 FrozenSettlementSource 取得已建单冻结条款后再 Prepare；
//   - 无冻结快照 → 返回 ErrFrozenSettlementNotFound，禁止回退当前 Runtime Config（避免换版后带错版本摘要）；
//   - 固定价无报价 → 保持 LoadRuntimeConfig。
func (o PaymentOrchestrator) Settle(ctx context.Context, request *http.Request, retry PaymentRetry) (PaymentOrchestrationResult, error) {
	if o.Configs == nil || o.Orders == nil || request == nil || strings.TrimSpace(retry.RawHeader) == "" {
		return PaymentOrchestrationResult{}, ErrPaymentOrderClientInvalid
	}
	agentAuth, err := agentAuthFromRequest(request)
	if err != nil {
		slog.WarnContext(ctx, "provider_agent_auth_headers_invalid", "reason", "missing_or_duplicate_header")
		return PaymentOrchestrationResult{}, err
	}
	quoteID, err := resolveQuoteID(request, retry)
	if err != nil {
		return PaymentOrchestrationResult{}, err
	}
	resolver := o.PaymentIdentifier
	if resolver == nil {
		resolver = DefaultPaymentIdentifier
	}
	paymentIdentifier, err := resolver(retry)
	if err != nil || !validPaymentIdentifier(paymentIdentifier) {
		return PaymentOrchestrationResult{}, ErrPaymentOrderClientInvalid
	}
	version, err := o.resolveSettlementVersion(ctx, quoteID, paymentIdentifier)
	if err != nil {
		return PaymentOrchestrationResult{}, err
	}
	binding, err := o.RequestBinder.Bind(request, version.ServiceID, version.ConfigVersion, version.ResourceURL)
	if err != nil {
		return PaymentOrchestrationResult{}, err
	}
	if version.Quote != nil {
		if binding.RequestHash != version.Quote.RequestHash {
			return PaymentOrchestrationResult{}, ErrQuoteBindingMismatch
		}
		if version.Quote.ServiceID != version.ServiceID || version.Quote.ConfigVersion != version.ConfigVersion || version.Quote.ResourceURL != version.ResourceURL {
			return PaymentOrchestrationResult{}, ErrQuoteBindingMismatch
		}
	}
	if version.Frozen != nil && strings.TrimSpace(version.Frozen.RequestHash) != "" && binding.RequestHash != version.Frozen.RequestHash {
		return PaymentOrchestrationResult{}, ErrQuoteBindingMismatch
	}
	fingerprint, err := paymentPayloadFingerprint(retry)
	if err != nil {
		return PaymentOrchestrationResult{}, err
	}
	prepared, err := o.Orders.Prepare(ctx, PreparePaymentOrderInput{
		ServiceID: version.ServiceID, ConfigVersion: version.ConfigVersion, QuoteID: quoteID, PaymentIdentifier: paymentIdentifier,
		PaymentSignature: retry.RawHeader, Request: binding, IdempotencyKey: "prepare_" + fingerprint, AgentAuth: agentAuth,
	})
	if err != nil {
		return PaymentOrchestrationResult{}, err
	}
	result := PaymentOrchestrationResult{Order: prepared, State: SettlementPending, RequestBinding: binding, QuoteID: quoteID}
	if !prepared.SettlementLeaseAcquired {
		if prepared.PaymentStatus != "PAID" {
			// 另一个实例可能正在广播或等待确认。此分支宁可要求调用方稍后重试，
			// 也不能绕过 lease 再发一次结算，或提前把请求交给业务服务。
			return result, nil
		}
		reader, ok := o.Orders.(ConfirmedSettlementReader)
		if !ok {
			return PaymentOrchestrationResult{}, ErrPaymentOrderClientInvalid
		}
		settlement, err := reader.LoadConfirmedSettlement(ctx, prepared.PaymentOrderID)
		if err != nil {
			return PaymentOrchestrationResult{}, err
		}
		if settlement.State != SettlementConfirmed || settlement.PaymentOrderID != prepared.PaymentOrderID ||
			settlement.PaymentStatus != "PAID" || settlement.CollectionStatus != "CONFIRMED" ||
			strings.TrimSpace(settlement.PaymentResponse) == "" {
			return PaymentOrchestrationResult{}, ErrPaymentOrderClientInvalid
		}
		result.State, result.Settlement = SettlementConfirmed, settlement
		return result, nil
	}
	settlement, err := o.Orders.Settle(ctx, SettlePaymentOrderInput{
		PaymentOrderID: prepared.PaymentOrderID, SettlementLeaseToken: prepared.SettlementLeaseToken,
		IdempotencyKey: settlementIdempotencyKey(prepared.PaymentOrderID), AgentAuth: agentAuth,
	})
	if err != nil {
		return PaymentOrchestrationResult{}, err
	}
	result.State, result.Settlement = settlement.State, settlement
	return result, nil
}

func (o PaymentOrchestrator) resolveSettlementVersion(ctx context.Context, quoteID, paymentIdentifier string) (settlementVersion, error) {
	if quoteID == "" {
		config, err := o.loadRuntimeSettlementVersion(ctx)
		if err != nil {
			return settlementVersion{}, err
		}
		return config, nil
	}
	if o.Quotes == nil {
		return settlementVersion{}, ErrQuoteClientInvalid
	}
	quote, err := o.Quotes.GetQuote(ctx, quoteID)
	if err == nil {
		if strings.TrimSpace(quote.ServiceID) == "" || quote.ConfigVersion < 1 || strings.TrimSpace(quote.ResourceURL) == "" {
			return settlementVersion{}, ErrQuoteClientInvalid
		}
		copy := cloneAuthoritativeQuote(quote)
		return settlementVersion{
			ServiceID: quote.ServiceID, ConfigVersion: quote.ConfigVersion, ResourceURL: strings.TrimSpace(quote.ResourceURL),
			Quote: &copy,
		}, nil
	}
	if !errors.Is(err, ErrQuoteNotFound) {
		return settlementVersion{}, err
	}

	// 报价不可读：只能用已建单冻结快照恢复。禁止回退当前 Runtime Config，否则换版后
	// 会用 vN+1 重算 request_hash 进入 Prepare。
	// TODO(dev-B, wait-X402-04): wire FrozenSettlementSource to AgentPay order/quote snapshot API.
	if o.FrozenSettlements == nil {
		return settlementVersion{}, ErrFrozenSettlementNotFound
	}
	frozen, lookupErr := o.FrozenSettlements.LookupFrozenSettlement(ctx, quoteID, paymentIdentifier)
	if lookupErr != nil {
		if errors.Is(lookupErr, ErrFrozenSettlementNotFound) {
			return settlementVersion{}, ErrFrozenSettlementNotFound
		}
		return settlementVersion{}, lookupErr
	}
	if err := validateFrozenSettlement(frozen); err != nil {
		return settlementVersion{}, err
	}
	copy := frozen
	return settlementVersion{
		ServiceID: frozen.ServiceID, ConfigVersion: frozen.ConfigVersion, ResourceURL: strings.TrimSpace(frozen.ResourceURL),
		Frozen: &copy,
	}, nil
}

func validateFrozenSettlement(frozen FrozenSettlement) error {
	if !validPaymentIdentifier(frozen.ServiceID) || frozen.ConfigVersion < 1 || strings.TrimSpace(frozen.ResourceURL) == "" {
		return ErrFrozenSettlementInvalid
	}
	if hash := strings.TrimSpace(frozen.RequestHash); hash != "" && !validRequestHash(hash) {
		return ErrFrozenSettlementInvalid
	}
	return nil
}

func (o PaymentOrchestrator) loadRuntimeSettlementVersion(ctx context.Context) (settlementVersion, error) {
	config, err := o.Configs.LoadRuntimeConfig(ctx)
	if err != nil {
		return settlementVersion{}, err
	}
	if strings.TrimSpace(config.ServiceID) == "" || config.ConfigVersion < 1 || config.PaymentRequired.Resource == nil ||
		strings.TrimSpace(config.PaymentRequired.Resource.URL) == "" || validatePaymentRequired(config.PaymentRequired) != nil {
		return settlementVersion{}, ErrRuntimeConfigInvalid
	}
	return settlementVersion{
		ServiceID: config.ServiceID, ConfigVersion: config.ConfigVersion,
		ResourceURL: strings.TrimSpace(config.PaymentRequired.Resource.URL),
	}, nil
}

// resolveQuoteID 解析动态报价引用。
// 固定价：头与 accepted.extra.quoteId 都缺失 → 空字符串。
// 动态：X402-01 要求 X-AgentPay-Quote-Id 与 accepted.extra.quoteId 都传且同值；缺一或不一致拒绝。
func resolveQuoteID(request *http.Request, retry PaymentRetry) (string, error) {
	headers := request.Header.Values(QuoteIDHeader)
	if len(headers) > 1 {
		return "", ErrQuoteBindingMismatch
	}
	headerID := ""
	if len(headers) == 1 {
		headerID = strings.TrimSpace(headers[0])
	}
	payloadID := ""
	if retry.Payload.Accepted.Extra != nil {
		if raw, ok := retry.Payload.Accepted.Extra[QuoteIDExtraKey]; ok {
			value, ok := raw.(string)
			if !ok {
				return "", ErrQuoteBindingMismatch
			}
			payloadID = strings.TrimSpace(value)
		}
	}
	switch {
	case headerID == "" && payloadID == "":
		return "", nil
	case headerID == "" || payloadID == "":
		return "", ErrQuoteBindingMismatch
	case headerID != payloadID:
		return "", ErrQuoteBindingMismatch
	default:
		return headerID, nil
	}
}

// DefaultPaymentIdentifier 基于与 B3 解密后相同的规范化 PaymentPayload 计算。
// 它不暴露签名明文；完整 SHA-256 留在服务端幂等关系中，冲突概率可忽略。
func DefaultPaymentIdentifier(retry PaymentRetry) (string, error) {
	fingerprint, err := paymentPayloadFingerprint(retry)
	if err != nil {
		return "", err
	}
	return "pay_" + fingerprint, nil
}

func paymentPayloadFingerprint(retry PaymentRetry) (string, error) {
	canonical, err := json.Marshal(retry.Payload)
	if err != nil || len(canonical) == 0 {
		return "", ErrPaymentSignatureInvalid
	}
	digest := sha256.Sum256(canonical)
	return hex.EncodeToString(digest[:]), nil
}

func settlementIdempotencyKey(paymentOrderID string) string {
	// 不把订单 ID（可能携带业务可关联信息）直接作为外发 Header；哈希后仍可在
	// 同一订单的 HTTP 重试中稳定复用，且长度始终小于平台的 128 字符限制。
	digest := sha256.Sum256([]byte(paymentOrderID))
	return "settle_" + hex.EncodeToString(digest[:])
}

func (r PaymentOrchestrationResult) Confirmed() bool { return r.State == SettlementConfirmed }
