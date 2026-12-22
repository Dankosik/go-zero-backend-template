package catalog

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/rpc/gen/catalogv1"
)

type Service struct {
	catalogv1.UnimplementedCatalogServiceServer
	AmountMinor int64
}

func (s Service) GetOffer(_ context.Context, req *catalogv1.GetOfferRequest) (*catalogv1.GetOfferResponse, error) {
	if req.GetProductId() != "00000000-0000-4000-8000-000000000001" {
		return nil, status.Error(codes.NotFound, "unknown product")
	}
	return &catalogv1.GetOfferResponse{
		ProductId: req.GetProductId(), AmountMinor: new(s.AmountMinor), Currency: "USD", OfferRevision: new(int64(7)),
	}, nil
}
