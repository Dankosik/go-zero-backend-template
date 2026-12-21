//go:build smoke

package smoke_test

import (
	"context"
	"testing"

	"example.com/backend/internal/gen/ratesv1"
	"example.com/backend/internal/probe"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type controlledPeer struct {
	ratesv1.UnimplementedRatesServiceServer
	hold *probe.Hold
}

func (p controlledPeer) GetRate(ctx context.Context, req *ratesv1.GetRateRequest) (*ratesv1.GetRateResponse, error) {
	if req.GetTier() != "priority" {
		return nil, status.Error(codes.InvalidArgument, "unexpected tier")
	}
	if err := p.hold.Wait(ctx); err != nil {
		return nil, err
	}
	return &ratesv1.GetRateResponse{Tier: new("priority"), RateBps: new(int64(250))}, nil
}

func TestSmoke(t *testing.T) {
	const path = "/v1/quotes"
	paid := probe.Post{Path: path, Body: `{"source":"remote","tier":"priority","amount_cents":12345}`, Status: 200, Want: `{"source":"remote","tier":"priority","amount_cents":12345,"rate_bps":250,"fee_cents":308}`}
	free := probe.Post{Path: path, Body: `{"source":"local","tier":"free","amount_cents":0}`, Status: 200, Want: `{"source":"local","tier":"free","amount_cents":0,"rate_bps":0,"fee_cents":0}`}
	probe.HTTP(t, []probe.Post{paid, free}, map[string]probe.Dependency{
		"rates/rates": {
			Ready:  503,
			Outage: []probe.Post{{Path: path, Body: paid.Body, Status: 503, Want: "unavailable"}, free},
			Register: func(server *grpc.Server, h *probe.Hold) {
				ratesv1.RegisterRatesServiceServer(server, controlledPeer{hold: h})
			},
		},
	})
}
