# AgentPay Provider SDK for Go

Official Go SDK for protecting an HTTP API or MCP endpoint with AgentPay's public x402 v2 payment profile on BOT Chain.

The SDK returns a `402 Payment Required` challenge, safely binds a signed retry to the original request, and orchestrates AgentPay's `Prepare -> Settle -> Fulfillment` workflow. It never holds a payer private key, broadcasts a transaction itself, or replaces AgentPay's server-side payment validation.

For a per-request quote, `DynamicProvider.Middleware` sends `X-AgentPay-Quote-Expires-At` with `PAYMENT-REQUIRED` on the same `402` response. The header carries AgentPay's `expires_at` for `accepts[0].extra.quoteId` in UTC RFC3339 with fractional seconds preserved. Fixed-price challenges omit the header.

## AgentAuth payment execution

For an AgentAuth protected payment retry, send both `X-AgentAuth-Payment-Execution` and `X-AgentAuth-Claim-Receipt`. The SDK passes them as `agent_auth` metadata to AgentPay's Prepare and Settle endpoints. AgentPay verifies the Receipt and binds the execution to its original order. Requests with neither header keep the existing flow; requests with only one header are rejected. Provider applications should not parse or log the Receipt.

## Install

```bash
go get github.com/BOTChainLabs/agentpay-provider-go@v0.1.2-rc.2
```

## Compatibility

| Item | Supported value |
| --- | --- |
| AgentPay API | `/v1` |
| x402 | v2 |
| Public profile | `exact + permit2 + upfront` |
| Asset | configured BOT Chain USDT |
| Payer | EOA-compatible signer |

Kernel, Session Key and other private profiles are deliberately not part of this SDK.

## Security

Configure the Provider API key only in the Provider's server-side secret store. Do not send it to browsers, payer agents, or application responses. See [SECURITY.md](SECURITY.md) for reporting guidance.

## Confirmed Payment Receipt (Reconciliation)

For background reconciliation or refund accounting, use `HTTPPaymentOrderClient.LoadReceipt` (via `ReceiptReader`) with a project API key that has the `agentpay:order:read` scope. `LoadReceipt` calls `GET /v1/payment-orders/{id}/receipt` and returns confirmed, undisputed payment facts (`payer_address`, `receiver_address`, `amount`, `asset`, CAIP-2 `network`, `transaction`, `confirmed_block_number`, `paid_at`).

```go
orders, err := agentpayprovider.NewHTTPPaymentOrderClient(baseURL, readAPIKey, nil)
if err != nil {
    return err
}
receipt, err := orders.LoadReceipt(ctx, paymentOrderID)
if err != nil {
    var sdkErr *agentpayprovider.SDKError
    if errors.As(err, &sdkErr) {
        switch sdkErr.Code {
        case agentpayprovider.CodePaymentNotConfirmed,
            agentpayprovider.CodePaymentIntegrityDisputed,
            agentpayprovider.CodePaymentOrderNotFound,
            agentpayprovider.CodeInsufficientScope,
            agentpayprovider.CodeReceiptAccessDenied:
            // Do not treat as a confirmed payment fact.
        }
    }
    return err
}
_ = receipt.Amount // atomic units on receipt.Network / receipt.Asset
```

Keep `LoadConfirmedSettlement` strictly for pre-fulfillment recovery of `PAYMENT-RESPONSE`; do not call `LoadReceipt` inside settlement orchestration.

## Development

```bash
go test ./...
go vet ./...
```

## License

Apache-2.0. See [LICENSE](LICENSE).
