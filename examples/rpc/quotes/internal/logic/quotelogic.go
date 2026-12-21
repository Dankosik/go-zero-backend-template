// Code scaffolded by goctl. Safe to edit.
// goctl 1.11.0

package logic

import (
	"context"
	"errors"
)

const (
	maxAmountCents = 1_000_000_000
	basisPoints    = 10_000
)

var (
	ErrInvalidRequest = errors.New("invalid quote request")
	ErrInvalidReply   = errors.New("invalid rate reply")
	ErrUnavailable    = errors.New("rate unavailable")
)

type QuoteLogic struct {
	LookupRate func(context.Context, string) (int64, error)
}

type Price struct {
	RateBPS  int64
	FeeCents int64
}

func (l QuoteLogic) Quote(ctx context.Context, source, tier string, amountCents int64) (Price, error) {
	if err := ctx.Err(); err != nil {
		return Price{}, err
	}
	if amountCents < 0 || amountCents > maxAmountCents {
		return Price{}, ErrInvalidRequest
	}
	if source == "local" && tier == "free" {
		return Price{}, nil
	}
	if source != "remote" || (tier != "standard" && tier != "priority") {
		return Price{}, ErrInvalidRequest
	}

	rate, err := l.LookupRate(ctx, tier)
	if err != nil {
		return Price{}, err
	}
	if rate < 1 || rate > basisPoints {
		return Price{}, ErrInvalidReply
	}
	return Price{RateBPS: rate, FeeCents: amountCents * rate / basisPoints}, nil
}
