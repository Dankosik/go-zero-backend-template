package clients

import (
	"context"
	"errors"
	"testing"
	"time"

	"example.com/backend/examples/rpc/gen/ratesv1"
	"example.com/backend/examples/rpc/quotes/internal/logic"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type ratePeer func(context.Context, *ratesv1.GetRateRequest) (*ratesv1.GetRateResponse, error)

func (p ratePeer) GetRate(ctx context.Context, req *ratesv1.GetRateRequest, _ ...grpc.CallOption) (*ratesv1.GetRateResponse, error) {
	return p(ctx, req)
}

func TestLookupRate(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	tier, rate := "standard", int64(123)
	valid := &ratesv1.GetRateResponse{Tier: &tier, RateBps: &rate}
	for _, tc := range []struct {
		name    string
		reply   *ratesv1.GetRateResponse
		err     error
		want    int64
		wantErr error
	}{
		{"valid", valid, nil, rate, nil},
		{"empty", nil, nil, 0, logic.ErrInvalidReply},
		{"missing tier", &ratesv1.GetRateResponse{RateBps: &rate}, nil, 0, logic.ErrInvalidReply},
		{"missing rate", &ratesv1.GetRateResponse{Tier: &tier}, nil, 0, logic.ErrInvalidReply},
		{"wrong tier", &ratesv1.GetRateResponse{Tier: new("priority"), RateBps: &rate}, nil, 0, logic.ErrInvalidReply},
		{"unavailable", valid, status.Error(codes.Unavailable, "internal detail"), 0, logic.ErrUnavailable},
		{"deadline", nil, status.Error(codes.DeadlineExceeded, "internal detail"), 0, context.DeadlineExceeded},
		{"local timeout", nil, context.DeadlineExceeded, 0, context.DeadlineExceeded},
	} {
		peer := ratePeer(func(got context.Context, req *ratesv1.GetRateRequest) (*ratesv1.GetRateResponse, error) {
			if got != ctx || req.GetTier() != tier {
				t.Fatal("rate request lost the caller's deadline or tier")
			}
			return tc.reply, tc.err
		})
		got, err := (Rates{Client: peer}).LookupRate(ctx, tier)
		if got != tc.want || !errors.Is(err, tc.wantErr) {
			t.Errorf("%s returned %d, %v", tc.name, got, err)
		}
	}
}

func TestCanceledLookupDiscardsLateReply(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	peer := ratePeer(func(ctx context.Context, req *ratesv1.GetRateRequest) (*ratesv1.GetRateResponse, error) {
		cancel()
		if ctx.Err() != context.Canceled {
			t.Fatal("cancellation did not reach Rates")
		}
		return &ratesv1.GetRateResponse{Tier: req.Tier, RateBps: new(int64(100))}, nil
	})
	got, err := (Rates{Client: peer}).LookupRate(ctx, "standard")
	if got != 0 || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled lookup returned %d, %v", got, err)
	}
}
