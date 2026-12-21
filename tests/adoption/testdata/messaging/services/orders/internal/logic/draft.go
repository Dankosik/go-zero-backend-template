package logic

import (
	"context"
	"errors"
	"sync"
	"time"

	"example.com/backend/internal/platform/peer"
	"example.com/backend/tests/adoption/testdata/messaging/internal/gen/catalogv1"
	"example.com/backend/tests/adoption/testdata/messaging/services/orders/internal/pressure"
	"example.com/backend/tests/adoption/testdata/messaging/services/orders/internal/repository"

	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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
		return saved, err
	}
	if _, present := d.active.LoadOrStore(req, struct{}{}); present {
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
			return saved, lookupErr
		}
		return repository.Response{}, err
	}
	return d.Store.Save(ctx, req, d.Gate.PermitCommit)
}

func (d *Drafts) offer(ctx context.Context, intent repository.Intent) error {
	stage, cancel := peer.WithReserve(ctx, 900*time.Millisecond)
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
