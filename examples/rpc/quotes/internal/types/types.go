package types

type QuoteRequest struct {
	Source      *string `json:"source"`
	Tier        *string `json:"tier"`
	AmountCents *int64  `json:"amount_cents"`
}

type QuoteResponse struct {
	Source      string `json:"source"`
	Tier        string `json:"tier"`
	AmountCents int64  `json:"amount_cents"`
	RateBps     int64  `json:"rate_bps"`
	FeeCents    int64  `json:"fee_cents"`
}
