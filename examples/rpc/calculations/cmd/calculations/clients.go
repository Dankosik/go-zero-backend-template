package main

import (
	"context"
	"errors"
	"net/http"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/rpc/calculations/internal/logic"
	"example.com/backend/examples/rpc/gen/catalogv1"
	"example.com/backend/examples/rpc/gen/ratesv1"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/runtime"
)

type config struct {
	local.Config
	Peers struct {
		Rates   local.Peer
		Catalog local.Peer
	}
}

func (c config) Validate() error {
	if c.Peers.Rates.Target == c.Peers.Catalog.Target {
		return errors.New("rates and catalog require distinct targets")
	}
	return errors.Join(c.Peers.Rates.Validate(c.Config), c.Peers.Catalog.Validate(c.Config))
}

type serviceContext struct {
	Rates          ratesv1.RatesServiceClient
	Catalog        catalogv1.CatalogServiceClient
	rates, catalog *grpc.ClientConn
}

func (s *serviceContext) connect(c config) error {
	caller := rpcclient.Caller{ListenOn: c.ListenOn, TimeoutMillis: c.TimeoutMillis, MaxBytes: c.MaxBytes}
	var err error
	s.rates, err = rpcclient.ConnectLocal("rates", caller,
		rpcclient.Target{Target: c.Peers.Rates.Target, TimeoutMillis: c.Peers.Rates.TimeoutMillis})
	if err != nil {
		return err
	}
	s.catalog, err = rpcclient.ConnectLocal("catalog", caller,
		rpcclient.Target{Target: c.Peers.Catalog.Target, TimeoutMillis: c.Peers.Catalog.TimeoutMillis})
	if err != nil {
		return errors.Join(err, s.rates.Close())
	}
	s.Rates = ratesv1.NewRatesServiceClient(s.rates)
	s.Catalog = catalogv1.NewCatalogServiceClient(s.catalog)
	return nil
}

func (s *serviceContext) close() error {
	return errors.Join(s.catalog.Close(), s.rates.Close())
}

func (s *serviceContext) ready(ctx context.Context) bool {
	return rpcclient.Ready(ctx, s.rates)
}

func (s *serviceContext) rate(ctx context.Context, tier string) (int64, error) {
	r, err := s.Rates.GetRate(ctx, &ratesv1.GetRateRequest{Tier: &tier})
	if err != nil {
		return 0, lookupError(ctx, err)
	}
	if r.GetTier() != tier || r.RateBps == nil {
		return 0, logic.ErrInvalidReply
	}
	return r.GetRateBps(), nil
}

func (s *serviceContext) amount(ctx context.Context, product string) (int64, error) {
	r, err := s.Catalog.GetOffer(ctx, &catalogv1.GetOfferRequest{ProductId: product})
	if err != nil {
		return 0, lookupError(ctx, err)
	}
	if r.GetProductId() != product || r.AmountMinor == nil || r.GetCurrency() != "USD" || r.GetOfferRevision() < 1 {
		return 0, logic.ErrInvalidReply
	}
	return r.GetAmountMinor(), nil
}

type refusal int

func (r refusal) HTTPStatus() int { return int(r) }
func (r refusal) Error() string   { return http.StatusText(int(r)) }

func lookupError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	switch status.Code(err) {
	case codes.Unavailable:
		return logic.ErrUnavailable
	case codes.DeadlineExceeded:
		return context.DeadlineExceeded
	case codes.PermissionDenied, codes.Unauthenticated:
		return refusal(http.StatusForbidden)
	case codes.NotFound:
		return refusal(http.StatusNotFound)
	case codes.Aborted, codes.FailedPrecondition:
		return refusal(http.StatusConflict)
	default:
		return logic.ErrInvalidReply
	}
}
