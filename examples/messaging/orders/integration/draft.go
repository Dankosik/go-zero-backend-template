//go:build integration

package rehearsal

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/messaging/orders/internal/expiry"
	"example.com/backend/examples/messaging/orders/internal/expiryworker"
	"example.com/backend/examples/messaging/orders/internal/obligation"
	"example.com/backend/examples/messaging/orders/internal/repository"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/outbox/record"
)

type (
	Store            = repository.Store
	Request          = repository.Request
	Intent           = repository.Intent
	DraftExpiryCheck = expiry.DraftExpiryCheck
)

func Save(ctx context.Context, pool *pgxpool.Pool, key string) error {
	client, err := enqueue.NewInserter()
	if err != nil {
		return err
	}
	store := Store{Pool: pool, Inserter: client}
	_, err = store.Save(ctx, Request{
		TenantID:    "10000000-0000-4000-8000-000000000001",
		PrincipalID: "20000000-0000-4000-8000-000000000001",
		Key:         key,
		Intent:      Intent{ProductID: "00000000-0000-4000-8000-000000000001", Quantity: 1, AmountMinor: 100, Currency: "USD", OfferRevision: 7},
	}, func() bool { return true })
	return err
}

func RegisterExpiry(registry *jobs.Registry, pool *pgxpool.Pool) {
	jobs.Register(registry, "default", 2, &expiryworker.Worker{Pool: pool})
}

func Check(ctx context.Context, pool *pgxpool.Pool, jobID int64, pub outbox.PublishEventV1) error {
	return obligation.Check(ctx, pool, jobID, pub)
}
