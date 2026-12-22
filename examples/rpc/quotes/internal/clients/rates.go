package clients

import (
	"context"
	"errors"

	"example.com/backend/examples/rpc/gen/ratesv1"
	"example.com/backend/examples/rpc/quotes/internal/logic"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Rates struct {
	Client ratesv1.RatesServiceClient
}

func (r Rates) LookupRate(ctx context.Context, tier string) (int64, error) {
	reply, err := r.Client.GetRate(ctx, &ratesv1.GetRateRequest{Tier: new(tier)})
	if cause := ctx.Err(); cause != nil {
		return 0, cause
	}
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded {
			return 0, context.DeadlineExceeded
		}
		return 0, logic.ErrUnavailable
	}
	if reply == nil || reply.Tier == nil || reply.GetTier() != tier || reply.RateBps == nil {
		return 0, logic.ErrInvalidReply
	}
	return reply.GetRateBps(), nil
}
