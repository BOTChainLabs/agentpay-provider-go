package agentpayprovider

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestMemoryQuoteClientCreatesBoundChallenge(t *testing.T) {
	client := NewMemoryQuoteClient()
	template := orchestrationConfig().PaymentRequired
	input := CreateQuoteInput{
		ServiceID: "svc_1", ConfigVersion: 7, Method: "POST",
		ResourceURL: template.Resource.URL, RequestHash: strings.Repeat("a", 64),
		RequestHashVersion: requestHashVersionV1, AmountAtomic: "250000", PaymentTemplate: template,
	}
	quote, err := client.CreateQuote(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if quote.QuoteID == "" || quote.AmountAtomic != "250000" || quote.ConfigVersion != 7 {
		t.Fatalf("quote=%+v", quote)
	}
	accepted := quote.PaymentRequired.Accepts[0]
	if accepted.Amount != "250000" || accepted.Extra[QuoteIDExtraKey] != quote.QuoteID {
		t.Fatalf("accepted=%+v", accepted)
	}
	nonce, _ := accepted.Extra[Permit2NonceExtraKey].(string)
	expected, err := deriveQuotePermit2Nonce(quote.QuoteID, quote.RequestHash, accepted.Amount, accepted.PayTo, accepted.Asset, string(accepted.Network))
	if err != nil || nonce != expected {
		t.Fatalf("nonce=%q expected=%q err=%v", nonce, expected, err)
	}
	loaded, err := client.GetQuote(context.Background(), quote.QuoteID)
	if err != nil || loaded.RequestHash != quote.RequestHash {
		t.Fatalf("loaded=%+v err=%v", loaded, err)
	}
}

func TestMemoryQuoteClientRejectsAmountOrResourceMismatchOnValidate(t *testing.T) {
	client := NewMemoryQuoteClient()
	template := orchestrationConfig().PaymentRequired
	_, err := client.CreateQuote(context.Background(), CreateQuoteInput{
		ServiceID: "svc_1", ConfigVersion: 7, Method: "POST",
		ResourceURL: "https://other.example/resource", RequestHash: strings.Repeat("b", 64),
		RequestHashVersion: requestHashVersionV1, AmountAtomic: "100000", PaymentTemplate: template,
	})
	if err != ErrQuoteBindingMismatch {
		t.Fatalf("err=%v", err)
	}
}

func TestMemoryQuoteClientKeepsExpiredQuoteReadable(t *testing.T) {
	client := NewMemoryQuoteClient()
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	client.Now = func() time.Time { return now }
	client.TTL = time.Minute
	template := orchestrationConfig().PaymentRequired
	quote, err := client.CreateQuote(context.Background(), CreateQuoteInput{
		ServiceID: "svc_1", ConfigVersion: 7, Method: "POST",
		ResourceURL: template.Resource.URL, RequestHash: strings.Repeat("c", 64),
		RequestHashVersion: requestHashVersionV1, AmountAtomic: "100000", PaymentTemplate: template,
	})
	if err != nil {
		t.Fatal(err)
	}
	client.Now = func() time.Time { return now.Add(2 * time.Minute) }
	loaded, err := client.GetQuote(context.Background(), quote.QuoteID)
	if err != nil || loaded.QuoteID != quote.QuoteID {
		t.Fatalf("expired quotes must remain readable for settle bind: loaded=%+v err=%v", loaded, err)
	}
}
