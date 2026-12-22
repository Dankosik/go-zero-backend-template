package logic

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/rpc/gen/ratesv1"
	"example.com/backend/examples/rpc/rates/internal/svc"
)

type GetRateLogic struct {
	ctx context.Context //nolint:containedctx // go-zero goctl RPC logic scaffold stores request context
}

func NewGetRateLogic(ctx context.Context, _ *svc.ServiceContext) *GetRateLogic {
	return &GetRateLogic{ctx: ctx}
}

func (l *GetRateLogic) GetRate(in *ratesv1.GetRateRequest) (*ratesv1.GetRateResponse, error) {
	if err := l.ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	tier := in.GetTier()
	rate, ok := paidRate(tier)
	if !ok {
		return nil, status.Error(codes.InvalidArgument, "invalid tier")
	}
	return &ratesv1.GetRateResponse{Tier: &tier, RateBps: &rate}, nil
}

func paidRate(tier string) (int64, bool) {
	switch tier {
	case "standard":
		return 100, true
	case "priority":
		return 250, true
	default:
		return 0, false
	}
}
