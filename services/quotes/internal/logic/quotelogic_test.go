package logic

import (
	"context"
	"errors"
	"math"
	"testing"
)

func TestQuoteWithoutLookup(t *testing.T) {
	quotes := QuoteLogic{LookupRate: func(context.Context, string) (int64, error) {
		t.Fatal("unexpected paid rate lookup")
		return 0, nil
	}}
	for _, amount := range []int64{0, 1_000_000_000} {
		price, err := quotes.Quote(t.Context(), "local", "free", amount)
		if err != nil || price != (Price{}) {
			t.Errorf("free quote for %d = %+v, %v", amount, price, err)
		}
	}
	for _, tc := range []struct {
		source, tier string
		amount       int64
	}{
		{"local", "free", -1},
		{"remote", "priority", 1_000_000_001},
		{"local", "standard", 0},
		{"remote", "free", 0},
		{"remote", "Standard", 0},
		{"", "priority", 0},
	} {
		_, err := quotes.Quote(t.Context(), tc.source, tc.tier, tc.amount)
		if !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("quote for %+v returned %v", tc, err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := quotes.Quote(ctx, "remote", "standard", 1); !errors.Is(err, context.Canceled) {
		t.Errorf("canceled quote returned %v", err)
	}
}

func TestPaidQuote(t *testing.T) {
	for _, tc := range []struct {
		tier               string
		amount, rate, fee  int64
		lookupErr, wantErr error
	}{
		{"priority", 12_345, 250, 308, nil, nil},
		{"standard", 0, 100, 0, nil, nil},
		{"standard", 9_999, 1, 0, nil, nil},
		{"priority", 40, 250, 1, nil, nil},
		{"priority", 1_000_000_000, 10_000, 1_000_000_000, nil, nil},
		{"standard", 0, 0, 0, nil, ErrInvalidReply},
		{"priority", 1, -1, 0, nil, ErrInvalidReply},
		{"standard", 1, 10_001, 0, nil, ErrInvalidReply},
		{"priority", 1_000_000_000, math.MaxInt64, 0, nil, ErrInvalidReply},
		{"standard", 0, 100, 0, ErrUnavailable, ErrUnavailable},
	} {
		calls := 0
		quotes := QuoteLogic{LookupRate: func(ctx context.Context, tier string) (int64, error) {
			calls++
			if ctx != t.Context() || tier != tc.tier {
				t.Fatal("lookup lost the request context or tier")
			}
			return tc.rate, tc.lookupErr
		}}
		got, err := quotes.Quote(t.Context(), "remote", tc.tier, tc.amount)
		want := Price{}
		if tc.wantErr == nil {
			want = Price{RateBPS: tc.rate, FeeCents: tc.fee}
		}
		if calls != 1 || got != want || !errors.Is(err, tc.wantErr) {
			t.Errorf("quote for %+v = %+v, %v after %d lookups", tc, got, err, calls)
		}
	}
}
