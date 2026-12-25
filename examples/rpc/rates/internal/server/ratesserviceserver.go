package server

import (
	"context"

	"example.com/backend/examples/rpc/gen/ratesv1"
	"example.com/backend/examples/rpc/rates/internal/logic"
	"example.com/backend/examples/rpc/rates/internal/svc"
)

type RatesServiceServer struct {
	svcCtx *svc.ServiceContext
	ratesv1.UnimplementedRatesServiceServer
}

func NewRatesServiceServer(svcCtx *svc.ServiceContext) *RatesServiceServer {
	return &RatesServiceServer{
		svcCtx: svcCtx,
	}
}

func (s *RatesServiceServer) GetRate(ctx context.Context, in *ratesv1.GetRateRequest) (*ratesv1.GetRateResponse, error) {
	return logic.NewGetRateLogic(s.svcCtx).GetRate(ctx, in)
}
