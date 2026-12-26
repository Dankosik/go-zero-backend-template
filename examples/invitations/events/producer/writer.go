package producer

import (
	"context"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/events/contract"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
)

func Attach(extra *proc.Scope, pool *pgxpool.Pool) (func(context.Context, pgx.Tx, string) error, error) {
	if pool == nil {
		return nil, proc.ErrRegistration
	}
	client, err := enqueue.NewInserter()
	if err != nil {
		return nil, err
	}
	if err := extra.Require(func(ctx context.Context) error {
		start := time.Now()
		err := postgres.CheckTargetQuery(ctx, pool, "SELECT "+enqueue.InsertAccess)
		return (postgres.Observer{Pool: pool, Message: "invitations postgres"}).Observe(ctx, "delivery", start, err)
	}); err != nil {
		return nil, err
	}
	return func(ctx context.Context, tx pgx.Tx, invitation string) error {
		msg, err := contract.EncodeCreated(uuid.NewV7().String(), invitation, time.Now())
		if err != nil {
			return err
		}
		_, err = outbox.Record(ctx, tx, client, contract.Stream, msg)
		return err
	}, nil
}
