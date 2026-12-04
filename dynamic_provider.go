package agentpayprovider

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/x402-foundation/x402/go/v2/types"
)

// DynamicProvider 走逐请求报价挑战：402 的金额与绑定字段来自权威报价，而不是
// RuntimeConfig.Accepts[0].Amount。固定价路径继续使用 Provider / NewHTTPProvider。
//
// challenge 先 LoadRuntimeConfig 取 service_id / config_version / resource URL
// （以及 PER_REQUEST 的 payment_profile），再 CreateQuote。AgentPay X402-05 起
// 公开 Runtime Config 对 PER_REQUEST 返回空 accepts + payment_profile；
// NewHTTPRuntimeConfigFetcher + HTTPQuoteClient 可直接发首笔动态 402。
type DynamicProvider struct {
	Configs RuntimeConfigLoader
	Quotes  QuoteClient
	Binder  RequestBinder
	Price   BusinessPricer
	// Now 可选；用于挑战前过期校验。测试可注入，生产默认 time.Now。
	Now func() time.Time
}

// NewHTTPDynamicProvider 组装公开 Runtime Config 缓存 + HTTP 报价客户端。
// 调用方保留 Cache，以便服务暂停时 Invalidate；Price 必须由业务注入。
func NewHTTPDynamicProvider(baseURL, serviceID, apiKey string, client HTTPClient, price BusinessPricer) (*DynamicProvider, *Cache, error) {
	if price == nil {
		return nil, nil, ErrRuntimeConfigInvalid
	}
	fetcher, err := NewHTTPRuntimeConfigFetcher(baseURL, serviceID, client)
	if err != nil {
		return nil, nil, err
	}
	quotes, err := NewHTTPQuoteClient(baseURL, apiKey, client)
	if err != nil {
		return nil, nil, err
	}
	cache := NewCache(fetcher)
	return &DynamicProvider{Configs: cache, Quotes: quotes, Binder: RequestBinder{}, Price: price}, cache, nil
}

// Middleware 未签名时：Bind → 业务定价 → CreateQuote → 402；已签名时解析重试并交给下游 Settle。
func (p DynamicProvider) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if next == nil || p.Configs == nil || p.Quotes == nil || p.Price == nil {
			writeError(writer, classifyError(ErrRuntimeConfigInvalid))
			return
		}
		signatures := request.Header.Values(PaymentSignatureHeader)
		if len(signatures) > 1 {
			writeError(writer, classifyError(ErrPaymentSignatureInvalid))
			return
		}
		if len(signatures) == 1 {
			retry, err := ParsePaymentSignature(signatures[0])
			if err != nil {
				writeError(writer, classifyError(err))
				return
			}
			ctx := context.WithValue(request.Context(), paymentRetryContextKey{}, retry)
			next.ServeHTTP(writer, request.WithContext(ctx))
			return
		}
		required, err := p.challenge(request)
		if err != nil {
			writeError(writer, classifyError(err))
			return
		}
		writeChallenge(writer, required)
	})
}

func (p DynamicProvider) challenge(request *http.Request) (types.PaymentRequired, error) {
	config, err := p.Configs.LoadRuntimeConfig(request.Context())
	if err != nil {
		return types.PaymentRequired{}, err
	}
	if strings.TrimSpace(config.ServiceID) == "" || config.ConfigVersion < 1 || config.PaymentRequired.Resource == nil ||
		strings.TrimSpace(config.PaymentRequired.Resource.URL) == "" {
		return types.PaymentRequired{}, ErrRuntimeConfigInvalid
	}
	// 生产动态服务必须是 PER_REQUEST；单测仍可用带 accepts 的固定价文档当模板。
	if config.PricingMode != "" && !isPerRequestRuntimeConfig(config) {
		return types.PaymentRequired{}, ErrRuntimeConfigInvalid
	}
	template, err := paymentRequiredTemplateForQuote(config)
	if err != nil {
		return types.PaymentRequired{}, err
	}
	resourceURL := strings.TrimSpace(config.PaymentRequired.Resource.URL)
	binding, err := p.Binder.Bind(request, config.ServiceID, config.ConfigVersion, resourceURL)
	if err != nil {
		return types.PaymentRequired{}, err
	}
	amount, err := p.Price(request.Context(), request, binding)
	if err != nil {
		return types.PaymentRequired{}, err
	}
	if !validAtomicAmount(amount) {
		return types.PaymentRequired{}, ErrQuoteClientInvalid
	}
	input := CreateQuoteInput{
		ServiceID:          config.ServiceID,
		ConfigVersion:      config.ConfigVersion,
		Method:             binding.Method,
		ResourceURL:        resourceURL,
		RequestHash:        binding.RequestHash,
		RequestHashVersion: binding.RequestHashVersion,
		AmountAtomic:       amount,
		PaymentTemplate:    template,
	}
	quote, err := p.Quotes.CreateQuote(request.Context(), input)
	if err != nil {
		return types.PaymentRequired{}, err
	}
	// 不信任 QuoteClient 实现：发出 402 前复用条款校验，并拒绝已过期报价。
	if err := validateAuthoritativeQuote(quote, input); err != nil {
		return types.PaymentRequired{}, err
	}
	if err := ensureQuoteNotExpiredForChallenge(quote, p.now()); err != nil {
		return types.PaymentRequired{}, err
	}
	return quote.PaymentRequired, nil
}

func (p DynamicProvider) now() time.Time {
	if p.Now != nil {
		return p.Now()
	}
	return time.Now()
}
