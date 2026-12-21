package logic

import (
	"context"
	"errors"
	"time"

	"golang.org/x/sync/errgroup"
)

var (
	ErrInvalidRequest = errors.New("invalid request")
	ErrInvalidReply   = errors.New("invalid reply")
	ErrUnavailable    = errors.New("dependency unavailable")
)

type Calculator struct {
	Rate   func(context.Context, string) (int64, error)
	Amount func(context.Context, string) (int64, error)
}

type Result struct {
	RateBPS     int64  `json:"rate_bps"`
	AmountMinor *int64 `json:"amount_minor,omitzero"`
	FeeMinor    *int64 `json:"fee_minor,omitzero"`
	Missing     string `json:"missing,omitzero"`
}

func (c Calculator) Final(ctx context.Context, tier, product string) (Result, error) {
	return c.calculate(ctx, tier, product, false)
}

func (c Calculator) Preview(ctx context.Context, tier, product string) (Result, error) {
	return c.calculate(ctx, tier, product, true)
}

func (c Calculator) calculate(ctx context.Context, tier, product string, preview bool) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	if (tier != "priority" && tier != "standard") || product == "" {
		return Result{}, ErrInvalidRequest
	}
	const basisPoints = 10_000
	var rate int64
	var amount *int64
	reads, stage := errgroup.WithContext(ctx)
	reads.Go(func() error {
		r, err := c.Rate(stage, tier)
		if err != nil {
			return err
		}
		if r < 1 || r > basisPoints {
			return ErrInvalidReply
		}
		rate = r
		return nil
	})
	reads.Go(func() error {
		lookup := stage
		if preview {
			var cancel context.CancelFunc
			lookup, cancel = context.WithTimeout(stage, 120*time.Millisecond)
			defer cancel()
		}
		a, err := c.Amount(lookup, product)
		if preview && (errors.Is(err, ErrUnavailable) || errors.Is(err, context.DeadlineExceeded)) {
			return nil
		}
		if err != nil {
			return err
		}
		if a < 0 || a > 1_000_000_000 {
			return ErrInvalidReply
		}
		amount = &a
		return nil
	})
	if err := reads.Wait(); err != nil {
		return Result{}, err
	}
	if amount == nil {
		return Result{RateBPS: rate, Missing: "catalog"}, nil
	}
	return Result{RateBPS: rate, AmountMinor: amount, FeeMinor: new(*amount * rate / basisPoints)}, nil
}
