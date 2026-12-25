package server

import (
	"context"

	"example.com/backend/examples/rpc/gen/ratesv1"
	"example.com/backend/examples/rpc/rates/internal/logic"
)

type RatesServiceServer struct {
	ratesv1.UnimplementedRatesServiceServer
}

func NewRatesServiceServer() *RatesServiceServer {
	return &RatesServiceServer{}
}

func (*RatesServiceServer) GetRate(ctx context.Context, in *ratesv1.GetRateRequest) (*ratesv1.GetRateResponse, error) {
	return logic.GetRate(ctx, in)
}
