package logic

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/messaging/orders/internal/pressure"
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
	Gate    *pressure.Gate
	Catalog catalogv1.CatalogServiceClient
	active  sync.Map
}

func (d *Drafts) Create(ctx context.Context, req repository.Request) (repository.Response, error) {
	if saved, err := d.Store.Lookup(ctx, req); !errors.Is(err, pgx.ErrNoRows) {
		recordLookupOutcome(ctx, err)
		return saved, err
	}
	if _, present := d.active.LoadOrStore(req, struct{}{}); present {
		idempotency.RecordOutcome(ctx, repository.CreateOperation, idempotency.OutcomeInProgress)
		return repository.Response{}, ErrInProgress
	}
	defer d.active.Delete(req)
	if !d.Gate.Allow() {
		return repository.Response{}, repository.ErrUnavailable
	}
	defer d.Gate.Release()
	if err := d.offer(ctx, req.Intent); err != nil {
		if ctx.Err() != nil {
			return repository.Response{}, ctx.Err()
		}
		if saved, lookupErr := d.Store.Lookup(ctx, req); !errors.Is(lookupErr, pgx.ErrNoRows) {
			recordLookupOutcome(ctx, lookupErr)
			return saved, lookupErr
		}
		return repository.Response{}, err
	}
	return d.Store.Save(ctx, req, d.Gate.PermitCommit)
}

func recordLookupOutcome(ctx context.Context, err error) {
	switch {
	case err == nil:
		idempotency.RecordOutcome(ctx, repository.CreateOperation, idempotency.OutcomeReplayed)
	case errors.Is(err, repository.ErrUnknown):
		idempotency.RecordOutcome(ctx, repository.CreateOperation, idempotency.OutcomeUnknown)
	default:
		if _, ok := errors.AsType[*repository.MismatchError](err); ok {
			idempotency.RecordOutcome(ctx, repository.CreateOperation, idempotency.OutcomeMismatch)
		}
	}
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
