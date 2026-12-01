package agentpayprovider

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/x402-foundation/x402/go/v2/types"
)

const (
	maxQuoteResponseBytes = 256 << 10
	quoteBindingVersionV0 = "agentpay-quote-binding-v0"
)

// HTTPQuoteClient 对接 AgentPay X402-03 权威报价 API：
// POST /v1/payment-quotes、GET /v1/payment-quotes/{quote_id}。
// 生产路径应使用本实现；MemoryQuoteClient 仅保留给单测与本地 demo。
type HTTPQuoteClient struct {
	client         HTTPClient
	createEndpoint string
	getBaseURL     string
	apiKey         string
}

// NewHTTPQuoteClient 构造真实报价客户端。baseURL 可含部署前缀，例如 https://gateway.example/agentpay。
func NewHTTPQuoteClient(baseURL, apiKey string, client HTTPClient) (*HTTPQuoteClient, error) {
	baseURL = strings.TrimSpace(baseURL)
	if strings.TrimSpace(apiKey) == "" {
		return nil, ErrQuoteClientInvalid
	}
	parsed, err := url.Parse(baseURL)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") ||
		parsed.RawQuery != "" || parsed.Fragment != "" || parsed.User != nil {
		return nil, ErrQuoteClientInvalid
	}
	createEndpoint, err := url.JoinPath(baseURL, "v1", "payment-quotes")
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrQuoteClientInvalid, err)
	}
	getBaseURL, err := url.JoinPath(baseURL, "v1", "payment-quotes")
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrQuoteClientInvalid, err)
	}
	if client == nil {
		client = http.DefaultClient
	}
	return &HTTPQuoteClient{client: client, createEndpoint: createEndpoint, getBaseURL: getBaseURL, apiKey: apiKey}, nil
}

func (c *HTTPQuoteClient) CreateQuote(ctx context.Context, input CreateQuoteInput) (AuthoritativeQuote, error) {
	if c == nil || c.client == nil || c.createEndpoint == "" {
		return AuthoritativeQuote{}, ErrQuoteClientInvalid
	}
	if err := validateHTTPCreateQuoteInput(input); err != nil {
		return AuthoritativeQuote{}, err
	}
	body := struct {
		ServiceID     string `json:"service_id"`
		ConfigVersion int    `json:"config_version"`
		Amount        string `json:"amount"`
		Request       struct {
			Method             string `json:"method"`
			ResourceURL        string `json:"resource_url"`
			RequestHash        string `json:"request_hash"`
			RequestHashVersion string `json:"request_hash_version"`
		} `json:"request"`
	}{
		ServiceID:     strings.TrimSpace(input.ServiceID),
		ConfigVersion: input.ConfigVersion,
		Amount:        strings.TrimSpace(input.AmountAtomic),
	}
	body.Request.Method = strings.TrimSpace(input.Method)
	body.Request.ResourceURL = strings.TrimSpace(input.ResourceURL)
	body.Request.RequestHash = strings.ToLower(strings.TrimSpace(input.RequestHash))
	body.Request.RequestHashVersion = input.RequestHashVersion

	raw, err := c.doJSON(ctx, http.MethodPost, c.createEndpoint, body, http.StatusCreated)
	if err != nil {
		return AuthoritativeQuote{}, err
	}
	quote, err := decodeAuthoritativeQuote(raw)
	if err != nil {
		return AuthoritativeQuote{}, err
	}
	if err := validateAuthoritativeQuote(quote, input); err != nil {
		return AuthoritativeQuote{}, err
	}
	return quote, nil
}

func (c *HTTPQuoteClient) GetQuote(ctx context.Context, quoteID string) (AuthoritativeQuote, error) {
	if c == nil || c.client == nil || c.getBaseURL == "" {
		return AuthoritativeQuote{}, ErrQuoteClientInvalid
	}
	quoteID = strings.TrimSpace(quoteID)
	if !validPaymentIdentifier(quoteID) {
		return AuthoritativeQuote{}, ErrQuoteNotFound
	}
	endpoint, err := url.JoinPath(c.getBaseURL, quoteID)
	if err != nil {
		return AuthoritativeQuote{}, fmt.Errorf("%w: %v", ErrQuoteClientInvalid, err)
	}
	raw, err := c.doJSON(ctx, http.MethodGet, endpoint, nil, http.StatusOK)
	if err != nil {
		return AuthoritativeQuote{}, err
	}
	quote, err := decodeAuthoritativeQuote(raw)
	if err != nil {
		return AuthoritativeQuote{}, err
	}
	if quote.QuoteID != quoteID {
		return AuthoritativeQuote{}, ErrQuoteClientInvalid
	}
	if err := validateQuotedPaymentRequired(quote); err != nil {
		return AuthoritativeQuote{}, err
	}
	return quote, nil
}

func validateHTTPCreateQuoteInput(input CreateQuoteInput) error {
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
	// PaymentTemplate 仅 Memory stub 需要；HTTP 由服务端按版本生成 PaymentRequired。
	// 若调用方仍传入模板，则校验资源 URL 与 Create 入参一致，避免 DynamicProvider 误绑。
	if input.PaymentTemplate.Resource != nil && strings.TrimSpace(input.PaymentTemplate.Resource.URL) != "" &&
		strings.TrimSpace(input.PaymentTemplate.Resource.URL) != strings.TrimSpace(input.ResourceURL) {
		return ErrQuoteBindingMismatch
	}
	return nil
}

func (c *HTTPQuoteClient) doJSON(ctx context.Context, method, endpoint string, body any, expectedStatus int) (json.RawMessage, error) {
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("%w: 请求序列化失败", ErrQuoteClientInvalid)
		}
		reader = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(ctx, method, endpoint, reader)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrQuoteClientInvalid, err)
	}
	request.Header.Set("Accept", "application/json")
	request.Header.Set("X-API-Key", c.apiKey)
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := doWithoutRedirect(c.client, request)
	if err != nil {
		return nil, &SDKError{Code: CodeAgentPayUnavailable, Retryable: true, Cause: err}
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(response.Body, maxQuoteResponseBytes+1))
	if err != nil || len(raw) > maxQuoteResponseBytes {
		return nil, &SDKError{Code: CodeAgentPayUnavailable, Retryable: true, Cause: err}
	}
	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		return nil, mapQuoteError(decodeOrderAPIError(response.StatusCode, raw))
	}
	if response.StatusCode != expectedStatus {
		return nil, ErrQuoteClientInvalid
	}
	var envelope struct {
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil || len(envelope.Data) == 0 {
		return nil, ErrQuoteClientInvalid
	}
	return envelope.Data, nil
}

func decodeAuthoritativeQuote(raw json.RawMessage) (AuthoritativeQuote, error) {
	var document struct {
		QuoteID         string                `json:"quote_id"`
		ServiceID       string                `json:"service_id"`
		ConfigVersion   int                   `json:"config_version"`
		Amount          string                `json:"amount"`
		BindingVersion  string                `json:"binding_version"`
		ExpiresAt       time.Time             `json:"expires_at"`
		PaymentRequired types.PaymentRequired `json:"payment_required"`
		Request         struct {
			Method             string `json:"method"`
			ResourceURL        string `json:"resource_url"`
			RequestHash        string `json:"request_hash"`
			RequestHashVersion string `json:"request_hash_version"`
		} `json:"request"`
	}
	if err := json.Unmarshal(raw, &document); err != nil {
		return AuthoritativeQuote{}, ErrQuoteClientInvalid
	}
	if !validPaymentIdentifier(document.QuoteID) || !validPaymentIdentifier(document.ServiceID) || document.ConfigVersion < 1 {
		return AuthoritativeQuote{}, ErrQuoteClientInvalid
	}
	if document.BindingVersion != "" && document.BindingVersion != quoteBindingVersionV0 {
		return AuthoritativeQuote{}, ErrQuoteClientInvalid
	}
	if document.ExpiresAt.IsZero() || document.Request.RequestHashVersion != requestHashVersionV1 {
		return AuthoritativeQuote{}, ErrQuoteClientInvalid
	}
	resourceURL := strings.TrimSpace(document.Request.ResourceURL)
	if resourceURL == "" && document.PaymentRequired.Resource != nil {
		resourceURL = strings.TrimSpace(document.PaymentRequired.Resource.URL)
	}
	quote := AuthoritativeQuote{
		QuoteID:         document.QuoteID,
		ServiceID:       document.ServiceID,
		ConfigVersion:   document.ConfigVersion,
		AmountAtomic:    strings.TrimSpace(document.Amount),
		ExpiresAt:       document.ExpiresAt.UTC(),
		RequestHash:     strings.ToLower(strings.TrimSpace(document.Request.RequestHash)),
		ResourceURL:     resourceURL,
		PaymentRequired: clonePaymentRequired(document.PaymentRequired),
	}
	return quote, nil
}

func mapQuoteError(err error) error {
	remote, ok := err.(*SDKError)
	if !ok {
		return err
	}
	switch remote.Code {
	case CodeQuoteNotFound:
		return ErrQuoteNotFound
	case CodeQuoteExpired:
		return ErrQuoteExpired
	case CodeQuoteBindingMismatch, "QUOTE_NONCE_MISMATCH":
		return ErrQuoteBindingMismatch
	case "RATE_LIMITED", "QUOTE_UNAVAILABLE":
		return &SDKError{Code: CodeAgentPayUnavailable, Retryable: true, Cause: remote}
	case "INVALID_QUOTE_REQUEST", "SERVICE_VERSION_NOT_AVAILABLE", "REQUEST_TOO_LARGE":
		return &SDKError{Code: CodeQuoteClientInvalid, Retryable: false, Cause: remote}
	case "INVALID_API_KEY", "INSUFFICIENT_SCOPE":
		return &SDKError{Code: CodeServiceInactive, Retryable: false, Cause: remote}
	default:
		if remote.Code == CodeAgentPayUnavailable || remote.Retryable {
			return &SDKError{Code: CodeAgentPayUnavailable, Retryable: true, Cause: remote}
		}
		return &SDKError{Code: CodeQuoteClientInvalid, Retryable: false, Cause: remote}
	}
}
