package logic

import (
	"context"
	"errors"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/messaging/orders/internal/repository"
	"example.com/backend/examples/rpc/gen/catalogv1"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/peer/rpcclient"
)

var (
	ErrInProgress   = errors.New("same draft intent underway")
	ErrConflict     = errors.New("offer changed")
	ErrInvalidReply = errors.New("invalid catalog reply")
)

type Drafts struct {
	Store   repository.Store
	Catalog catalogv1.CatalogServiceClient
	active  sync.Map
}

func (d *Drafts) Create(ctx context.Context, req repository.Request) (repository.Response, error) {
	if saved, found, err := d.Store.Lookup(ctx, req); err != nil || found {
		return saved, err
	}
	if _, present := d.active.LoadOrStore(req, struct{}{}); present {
		idempotency.RecordOutcome(ctx, repository.CreateOperation, idempotency.OutcomeInProgress)
		return repository.Response{}, ErrInProgress
	}
	defer d.active.Delete(req)
	if err := d.offer(ctx, req.Intent); err != nil {
		if ctx.Err() != nil {
			return repository.Response{}, ctx.Err()
		}
		// active is process-local. Another process may have saved the response
		// during the catalog call, so prefer a saved result or a lookup error.
		if saved, found, lookupErr := d.Store.Lookup(ctx, req); lookupErr != nil || found {
			return saved, lookupErr
		}
		return repository.Response{}, err
	}
	return d.Store.Save(ctx, req)
}

func (d *Drafts) offer(ctx context.Context, intent repository.Intent) error {
	stage, cancel := rpcclient.WithReserve(ctx, 900*time.Millisecond)
	defer cancel()
	if err := stage.Err(); err != nil {
		return err
	}
	reply, err := d.Catalog.GetOffer(stage, &catalogv1.GetOfferRequest{ProductId: intent.ProductID})
	if err != nil {
		if status.Code(err) == codes.DeadlineExceeded {
			return context.DeadlineExceeded
		}
		return repository.ErrUnavailable
	}
	if reply.GetProductId() != intent.ProductID || reply.AmountMinor == nil || reply.GetAmountMinor() < 0 ||
		reply.GetCurrency() != "USD" || reply.GetOfferRevision() < 1 {
		return ErrInvalidReply
	}
	if reply.GetAmountMinor() != intent.AmountMinor || reply.GetCurrency() != intent.Currency || reply.GetOfferRevision() != intent.OfferRevision {
		return ErrConflict
	}
	return nil
}
