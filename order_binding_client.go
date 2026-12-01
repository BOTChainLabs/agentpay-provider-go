package agentpayprovider

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// FrozenOrderBinding 是 AgentPay 订单冻结读出口返回的 Bind 版本源字段。
type FrozenOrderBinding struct {
	PaymentOrderID    string
	QuoteID           string
	ServiceID         string
	ConfigVersion     int
	PaymentIdentifier string
	Request           RequestBinding
}

// FrozenOrderBindingClient 按 quote_id 读取已建单冻结绑定。
type FrozenOrderBindingClient interface {
	LookupFrozenOrderByQuote(context.Context, string) (FrozenOrderBinding, error)
}

// HTTPOrderBindingClient 对接 GET /v1/payment-orders:lookup。
type HTTPOrderBindingClient struct {
	client    HTTPClient
	lookupURL string
	apiKey    string
}

// NewHTTPOrderBindingClient 构造订单冻结读客户端。
func NewHTTPOrderBindingClient(baseURL, apiKey string, client HTTPClient) (*HTTPOrderBindingClient, error) {
	baseURL = strings.TrimSpace(baseURL)
	if strings.TrimSpace(apiKey) == "" {
		return nil, ErrPaymentOrderClientInvalid
	}
	parsed, err := url.Parse(baseURL)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") ||
		parsed.RawQuery != "" || parsed.Fragment != "" || parsed.User != nil {
		return nil, ErrPaymentOrderClientInvalid
	}
	endpoint, err := url.JoinPath(baseURL, "v1", "payment-orders:lookup")
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrPaymentOrderClientInvalid, err)
	}
	if client == nil {
		client = http.DefaultClient
	}
	return &HTTPOrderBindingClient{client: client, lookupURL: endpoint, apiKey: apiKey}, nil
}

func (c *HTTPOrderBindingClient) LookupFrozenOrderByQuote(ctx context.Context, quoteID string) (FrozenOrderBinding, error) {
	if c == nil || c.client == nil || c.lookupURL == "" {
		return FrozenOrderBinding{}, ErrPaymentOrderClientInvalid
	}
	quoteID = strings.TrimSpace(quoteID)
	if !validPaymentIdentifier(quoteID) {
		return FrozenOrderBinding{}, ErrFrozenSettlementNotFound
	}
	endpoint, err := url.Parse(c.lookupURL)
	if err != nil {
		return FrozenOrderBinding{}, fmt.Errorf("%w: %v", ErrPaymentOrderClientInvalid, err)
	}
	query := endpoint.Query()
	query.Set("quote_id", quoteID)
	endpoint.RawQuery = query.Encode()

	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return FrozenOrderBinding{}, fmt.Errorf("%w: %v", ErrPaymentOrderClientInvalid, err)
	}
	request.Header.Set("Accept", "application/json")
	request.Header.Set("X-API-Key", c.apiKey)
	response, err := doWithoutRedirect(c.client, request)
	if err != nil {
		return FrozenOrderBinding{}, &SDKError{Code: CodeAgentPayUnavailable, Retryable: true, Cause: err}
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(response.Body, maxPaymentOrderResponseBytes+1))
	if err != nil || len(raw) > maxPaymentOrderResponseBytes {
		return FrozenOrderBinding{}, &SDKError{Code: CodeAgentPayUnavailable, Retryable: true, Cause: err}
	}
	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		return FrozenOrderBinding{}, mapOrderBindingError(decodeOrderAPIError(response.StatusCode, raw))
	}
	var envelope struct {
		Data struct {
			PaymentOrderID    string `json:"payment_order_id"`
			QuoteID           string `json:"quote_id"`
			ServiceID         string `json:"service_id"`
			ConfigVersion     int    `json:"config_version"`
			PaymentIdentifier string `json:"payment_identifier"`
			Request           struct {
				Method             string `json:"method"`
				ResourceURL        string `json:"resource_url"`
				RequestHash        string `json:"request_hash"`
				RequestHashVersion string `json:"request_hash_version"`
			} `json:"request"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return FrozenOrderBinding{}, ErrPaymentOrderClientInvalid
	}
	binding := FrozenOrderBinding{
		PaymentOrderID: envelope.Data.PaymentOrderID, QuoteID: envelope.Data.QuoteID,
		ServiceID: envelope.Data.ServiceID, ConfigVersion: envelope.Data.ConfigVersion,
		PaymentIdentifier: envelope.Data.PaymentIdentifier,
		Request: RequestBinding{
			Method: envelope.Data.Request.Method, ResourceURL: envelope.Data.Request.ResourceURL,
			RequestHash:        strings.ToLower(strings.TrimSpace(envelope.Data.Request.RequestHash)),
			RequestHashVersion: envelope.Data.Request.RequestHashVersion,
		},
	}
	if binding.QuoteID != quoteID || !validPaymentIdentifier(binding.PaymentOrderID) || !validPaymentIdentifier(binding.ServiceID) ||
		binding.ConfigVersion < 1 || strings.TrimSpace(binding.Request.ResourceURL) == "" ||
		!validRequestHash(binding.Request.RequestHash) || binding.Request.RequestHashVersion != requestHashVersionV1 {
		return FrozenOrderBinding{}, ErrPaymentOrderClientInvalid
	}
	return binding, nil
}

func mapOrderBindingError(err error) error {
	remote, ok := err.(*SDKError)
	if !ok {
		return err
	}
	switch remote.Code {
	case "ORDER_NOT_FOUND":
		return ErrFrozenSettlementNotFound
	case "INVALID_ORDER_LOOKUP":
		return ErrFrozenSettlementInvalid
	case CodeAgentPayUnavailable, "ORDER_LOOKUP_UNAVAILABLE":
		return &SDKError{Code: CodeAgentPayUnavailable, Retryable: true, Cause: remote}
	default:
		if remote.Retryable {
			return &SDKError{Code: CodeAgentPayUnavailable, Retryable: true, Cause: remote}
		}
		return ErrFrozenSettlementNotFound
	}
}

// OrderFrozenSettlementSource 用已建单冻结读出口恢复 Bind 版本源（X402-06 P2）。
// 覆盖 GetQuote 404 但订单已存在的跨进程恢复；生产应作为 FrozenSettlements 默认实现。
type OrderFrozenSettlementSource struct {
	Orders FrozenOrderBindingClient
}

func (s OrderFrozenSettlementSource) LookupFrozenSettlement(ctx context.Context, quoteID, paymentIdentifier string) (FrozenSettlement, error) {
	if s.Orders == nil {
		return FrozenSettlement{}, ErrFrozenSettlementNotFound
	}
	binding, err := s.Orders.LookupFrozenOrderByQuote(ctx, quoteID)
	if err != nil {
		return FrozenSettlement{}, err
	}
	if paymentIdentifier != "" && binding.PaymentIdentifier != "" && binding.PaymentIdentifier != paymentIdentifier {
		return FrozenSettlement{}, ErrFrozenSettlementNotFound
	}
	frozen := FrozenSettlement{
		ServiceID:     binding.ServiceID,
		ConfigVersion: binding.ConfigVersion,
		ResourceURL:   binding.Request.ResourceURL,
		RequestHash:   binding.Request.RequestHash,
	}
	if err := validateFrozenSettlement(frozen); err != nil {
		return FrozenSettlement{}, err
	}
	return frozen, nil
}
