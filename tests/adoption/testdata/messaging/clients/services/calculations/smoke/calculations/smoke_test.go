//go:build smoke

package smoke_test

import (
	"context"
	"testing"

	"example.com/backend/internal/gen/ratesv1"
	"example.com/backend/internal/probe"
	"example.com/backend/tests/adoption/testdata/messaging/internal/gen/catalogv1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestSmoke(t *testing.T) {
	const request = `{"tier":"priority","product_id":"00000000-0000-4000-8000-000000000001"}`
	const complete = `{"amount_minor":12345,"rate_bps":250,"fee_minor":308}`
	const unavailable = "dependency_unavailable"
	healthy := []probe.Post{
		{Path: "/final", Body: request, Status: 200, Want: complete, WaitForPeers: unavailable},
		{Path: "/preview", Body: request, Status: 200, Want: complete},
		{Path: "/final", Body: `{}`, Status: 400, Want: "invalid_request"},
	}
	noFinal := probe.Post{Path: "/final", Body: request, Status: 503, Want: unavailable}
	probe.HTTP(t, healthy, map[string]probe.Dependency{
		"rates/rates": {
			Ready: 503,
			Outage: []probe.Post{
				noFinal,
				{Path: "/preview", Body: request, Status: 503, Want: unavailable},
			},
			Register: func(server *grpc.Server, hold *probe.Hold) {
				ratesv1.RegisterRatesServiceServer(server, rates{hold: hold})
			},
		},
		"catalog/catalog": {
			Ready: 200,
			Outage: []probe.Post{
				noFinal,
				{Path: "/preview", Body: request, Status: 200, Want: `{"rate_bps":250,"missing":"catalog"}`},
			},
			Register: func(server *grpc.Server, hold *probe.Hold) {
				catalogv1.RegisterCatalogServiceServer(server, catalog{hold: hold})
			},
		},
	})
}

type rates struct {
	ratesv1.UnimplementedRatesServiceServer
	hold *probe.Hold
}

func (s rates) GetRate(ctx context.Context, req *ratesv1.GetRateRequest) (*ratesv1.GetRateResponse, error) {
	if req.GetTier() != "priority" {
		return nil, status.Error(codes.InvalidArgument, "unexpected tier")
	}
	if err := s.hold.Wait(ctx); err != nil {
		return nil, err
	}
	return &ratesv1.GetRateResponse{Tier: req.Tier, RateBps: new(int64(250))}, nil
}

type catalog struct {
	catalogv1.UnimplementedCatalogServiceServer
	hold *probe.Hold
}

func (s catalog) GetOffer(ctx context.Context, req *catalogv1.GetOfferRequest) (*catalogv1.GetOfferResponse, error) {
	if req.ProductId != "00000000-0000-4000-8000-000000000001" {
		return nil, status.Error(codes.InvalidArgument, "unexpected product")
	}
	if err := s.hold.Wait(ctx); err != nil {
		return nil, err
	}
	return &catalogv1.GetOfferResponse{
		ProductId: req.ProductId, AmountMinor: new(int64(12345)), Currency: "USD", OfferRevision: new(int64(7)),
	}, nil
}
