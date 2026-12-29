package agentpayprovider

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math/big"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/x402-foundation/x402/go/v2/types"
)

// X402-01 报价绑定草案常量（与 agentpay-service interop 对齐；等 A 升正式版后若有字段更名再改）。
const (
	QuoteIDExtraKey      = "quoteId"
	Permit2NonceExtraKey = "permit2Nonce"
	QuoteIDHeader        = "X-AgentPay-Quote-Id"
	quoteNonceAlgorithm  = "agentpay-quote-nonce-v0"
)

// QuoteExpiresAtHeader 是动态 402 的响应头，值为同次权威报价的 UTC RFC3339 截止时间，保留小数秒。
const QuoteExpiresAtHeader = "X-AgentPay-Quote-Expires-At"

// BusinessPricer 由 Gateway / Provider 业务实现：在请求已绑定后给出资产最小单位金额。
// Bind 已恢复 Body，回调可读与摘要相同的请求字节；返回值必须是资产最小单位十进制整数字符串。
type BusinessPricer func(ctx context.Context, request *http.Request, binding RequestBinding) (amountAtomic string, err error)

// QuoteClient 将业务金额兑换为 AgentPay 权威报价条款。
// 生产使用 HTTPQuoteClient（POST/GET /v1/payment-quotes）；MemoryQuoteClient 仅单测 / 本地 demo。
type QuoteClient interface {
	CreateQuote(context.Context, CreateQuoteInput) (AuthoritativeQuote, error)
	GetQuote(context.Context, string) (AuthoritativeQuote, error)
}

// CreateQuoteInput 是创建权威报价的最小入参。
type CreateQuoteInput struct {
	ServiceID          string
	ConfigVersion      int
	Method             string
	ResourceURL        string
	RequestHash        string
	RequestHashVersion string
	AmountAtomic       string
	// PaymentTemplate 仅 MemoryQuoteClient 需要（本地拼 PaymentRequired）。
	// HTTPQuoteClient 忽略该字段：服务端按服务版本生成冻结条款；若传入则只校验 Resource.URL 与 ResourceURL 一致。
	PaymentTemplate types.PaymentRequired
}

// AuthoritativeQuote 是一次冻结的权威支付条款（挑战与 Settle Bind 的版本源）。
type AuthoritativeQuote struct {
	QuoteID         string
	ServiceID       string
	ConfigVersion   int
	AmountAtomic    string
	ExpiresAt       time.Time
	RequestHash     string
	ResourceURL     string
	PaymentRequired types.PaymentRequired
}

// MemoryQuoteClient 是进程内 stub，仅用于单测与本地 demo；生产请用 NewHTTPQuoteClient。
type MemoryQuoteClient struct {
	mu     sync.Mutex
	quotes map[string]AuthoritativeQuote
	Now    func() time.Time
	TTL    time.Duration
	nextID int
}

func NewMemoryQuoteClient() *MemoryQuoteClient {
	return &MemoryQuoteClient{
		quotes: make(map[string]AuthoritativeQuote),
		Now:    time.Now,
		TTL:    5 * time.Minute,
	}
}

func (c *MemoryQuoteClient) CreateQuote(_ context.Context, input CreateQuoteInput) (AuthoritativeQuote, error) {
	if c == nil {
		return AuthoritativeQuote{}, ErrQuoteClientInvalid
	}
	if err := validateCreateQuoteInput(input); err != nil {
		return AuthoritativeQuote{}, err
	}
	now := c.now()
	ttl := c.TTL
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nextID++
	quoteID := fmt.Sprintf("qt_mem_%d", c.nextID)
	required, err := buildQuotedPaymentRequired(input, quoteID)
	if err != nil {
		return AuthoritativeQuote{}, err
	}
	quote := AuthoritativeQuote{
		QuoteID:         quoteID,
		ServiceID:       input.ServiceID,
		ConfigVersion:   input.ConfigVersion,
		AmountAtomic:    strings.TrimSpace(input.AmountAtomic),
		ExpiresAt:       now.Add(ttl),
		RequestHash:     strings.ToLower(strings.TrimSpace(input.RequestHash)),
		ResourceURL:     strings.TrimSpace(input.ResourceURL),
		PaymentRequired: required,
	}
	if err := validateAuthoritativeQuote(quote, input); err != nil {
		return AuthoritativeQuote{}, err
	}
	c.quotes[quoteID] = cloneAuthoritativeQuote(quote)
	return cloneAuthoritativeQuote(quote), nil
}

func (c *MemoryQuoteClient) GetQuote(_ context.Context, quoteID string) (AuthoritativeQuote, error) {
	if c == nil {
		return AuthoritativeQuote{}, ErrQuoteClientInvalid
	}
	quoteID = strings.TrimSpace(quoteID)
	if quoteID == "" {
		return AuthoritativeQuote{}, ErrQuoteNotFound
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	quote, ok := c.quotes[quoteID]
	if !ok {
		return AuthoritativeQuote{}, ErrQuoteNotFound
	}
	// 已建单后的过期报价仍须可读，以便 Settle 用冻结版本 Bind；是否允许新建单由 AgentPay Prepare 判定。
	return cloneAuthoritativeQuote(quote), nil
}

// Forget 删除内存中的报价，用于模拟进程重启后 stub 丢失（单测 / demo）。
func (c *MemoryQuoteClient) Forget(quoteID string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.quotes, strings.TrimSpace(quoteID))
}

func (c *MemoryQuoteClient) now() time.Time {
	if c.Now != nil {
		return c.Now()
	}
	return time.Now()
}

func validateCreateQuoteInput(input CreateQuoteInput) error {
	if !validPaymentIdentifier(input.ServiceID) || input.ConfigVersion < 1 {
		return ErrQuoteClientInvalid
	}
	if strings.TrimSpace(input.Method) == "" || strings.TrimSpace(input.ResourceURL) == "" {
		return ErrQuoteClientInvalid
	}
	if input.RequestHashVersion != requestHashVersionV1 || !validRequestHash(input.RequestHash) {
		return ErrQuoteClientInvalid
	}
	if !validAtomicAmount(input.AmountAtomic) {
		return ErrQuoteClientInvalid
	}
	if input.PaymentTemplate.Resource == nil || strings.TrimSpace(input.PaymentTemplate.Resource.URL) == "" {
		return ErrQuoteClientInvalid
	}
	if strings.TrimSpace(input.PaymentTemplate.Resource.URL) != strings.TrimSpace(input.ResourceURL) {
		return ErrQuoteBindingMismatch
	}
	if len(input.PaymentTemplate.Accepts) != 1 {
		return ErrQuoteClientInvalid
	}
	accepted := input.PaymentTemplate.Accepts[0]
	if accepted.Scheme != "exact" || accepted.Network == "" || accepted.Asset == "" || accepted.PayTo == "" ||
		accepted.Extra["assetTransferMethod"] != "permit2" || accepted.Extra["paymentFlow"] != "upfront" {
		return ErrQuoteClientInvalid
	}
	return nil
}

func validateAuthoritativeQuote(quote AuthoritativeQuote, input CreateQuoteInput) error {
	if strings.TrimSpace(quote.QuoteID) == "" || quote.ServiceID != input.ServiceID || quote.ConfigVersion != input.ConfigVersion {
		return ErrQuoteClientInvalid
	}
	if quote.AmountAtomic != strings.TrimSpace(input.AmountAtomic) || quote.RequestHash != strings.ToLower(strings.TrimSpace(input.RequestHash)) {
		return ErrQuoteBindingMismatch
	}
	if quote.ResourceURL != strings.TrimSpace(input.ResourceURL) {
		return ErrQuoteBindingMismatch
	}
	return validateQuotedPaymentRequired(quote)
}

// validateQuotedPaymentRequired 校验权威报价自身的 PaymentRequired 与绑定字段一致（不依赖 Create 入参）。
// DynamicProvider 在发出 402 前必须调用，避免真实 QuoteClient 返回错配条款。
func validateQuotedPaymentRequired(quote AuthoritativeQuote) error {
	if strings.TrimSpace(quote.QuoteID) == "" || strings.TrimSpace(quote.ServiceID) == "" || quote.ConfigVersion < 1 {
		return ErrQuoteClientInvalid
	}
	if !validAtomicAmount(quote.AmountAtomic) || !validRequestHash(quote.RequestHash) || strings.TrimSpace(quote.ResourceURL) == "" {
		return ErrQuoteClientInvalid
	}
	if quote.ExpiresAt.IsZero() {
		return ErrQuoteClientInvalid
	}
	if err := validatePaymentRequired(quote.PaymentRequired); err != nil {
		return ErrQuoteClientInvalid
	}
	if quote.PaymentRequired.Resource == nil || quote.PaymentRequired.Resource.URL != quote.ResourceURL {
		return ErrQuoteBindingMismatch
	}
	accepted := quote.PaymentRequired.Accepts[0]
	if accepted.Amount != quote.AmountAtomic {
		return ErrQuoteBindingMismatch
	}
	quoteID, ok := accepted.Extra[QuoteIDExtraKey].(string)
	if !ok || strings.TrimSpace(quoteID) != quote.QuoteID {
		return ErrQuoteBindingMismatch
	}
	nonce, ok := accepted.Extra[Permit2NonceExtraKey].(string)
	if !ok || strings.TrimSpace(nonce) == "" {
		return ErrQuoteBindingMismatch
	}
	expected, err := deriveQuotePermit2Nonce(quote.QuoteID, quote.RequestHash, accepted.Amount, accepted.PayTo, accepted.Asset, string(accepted.Network))
	if err != nil || nonce != expected {
		return ErrQuoteBindingMismatch
	}
	return nil
}

// ensureQuoteNotExpiredForChallenge 在发出 402 前检查报价仍在有效期内。
func ensureQuoteNotExpiredForChallenge(quote AuthoritativeQuote, now time.Time) error {
	if quote.ExpiresAt.IsZero() {
		return ErrQuoteClientInvalid
	}
	if !quote.ExpiresAt.After(now) {
		return ErrQuoteExpired
	}
	return nil
}

func buildQuotedPaymentRequired(input CreateQuoteInput, quoteID string) (types.PaymentRequired, error) {
	required := clonePaymentRequired(input.PaymentTemplate)
	if required.X402Version == 0 {
		required.X402Version = 2
	}
	accepted := required.Accepts[0]
	accepted.Amount = strings.TrimSpace(input.AmountAtomic)
	if accepted.Extra == nil {
		accepted.Extra = map[string]interface{}{}
	} else {
		extra := make(map[string]interface{}, len(accepted.Extra)+2)
		for key, value := range accepted.Extra {
			extra[key] = value
		}
		accepted.Extra = extra
	}
	accepted.Extra[QuoteIDExtraKey] = quoteID
	nonce, err := deriveQuotePermit2Nonce(
		quoteID,
		input.RequestHash,
		accepted.Amount,
		accepted.PayTo,
		accepted.Asset,
		string(accepted.Network),
	)
	if err != nil {
		return types.PaymentRequired{}, err
	}
	accepted.Extra[Permit2NonceExtraKey] = nonce
	required.Accepts[0] = accepted
	if required.Resource != nil {
		required.Resource.URL = strings.TrimSpace(input.ResourceURL)
	}
	return required, nil
}

func deriveQuotePermit2Nonce(quoteID, requestHash, amount, payTo, asset, network string) (string, error) {
	hash := strings.ToLower(strings.TrimSpace(requestHash))
	if !validRequestHash(hash) || strings.TrimSpace(quoteID) == "" || !validAtomicAmount(amount) {
		return "", ErrQuoteBindingMismatch
	}
	if strings.TrimSpace(payTo) == "" || strings.TrimSpace(asset) == "" || strings.TrimSpace(network) == "" {
		return "", ErrQuoteBindingMismatch
	}
	fields := []string{
		quoteNonceAlgorithm,
		strings.TrimSpace(quoteID),
		hash,
		strings.TrimSpace(amount),
		strings.ToLower(strings.TrimSpace(payTo)),
		strings.ToLower(strings.TrimSpace(asset)),
		strings.TrimSpace(network),
	}
	var canonical strings.Builder
	for _, field := range fields {
		_, _ = fmt.Fprintf(&canonical, "%d:%s", len([]byte(field)), field)
	}
	digest := sha256.Sum256([]byte(canonical.String()))
	return new(big.Int).SetBytes(digest[:]).String(), nil
}

func validRequestHash(value string) bool {
	value = strings.ToLower(strings.TrimSpace(value))
	if len(value) != 64 {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}

func validAtomicAmount(value string) bool {
	value = strings.TrimSpace(value)
	if value == "" || strings.HasPrefix(value, "-") || strings.HasPrefix(value, "+") {
		return false
	}
	amount, ok := new(big.Int).SetString(value, 10)
	return ok && amount.Sign() > 0
}

func cloneAuthoritativeQuote(quote AuthoritativeQuote) AuthoritativeQuote {
	quote.PaymentRequired = clonePaymentRequired(quote.PaymentRequired)
	return quote
}
