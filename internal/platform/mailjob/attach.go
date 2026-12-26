package mailjob

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
)

func Attach[T any](extra *proc.Scope, pool *pgxpool.Pool, spec func(T, time.Time) mailenqueue.Spec) (func(context.Context, pgx.Tx, T) error, error) {
	if pool == nil || spec == nil {
		return nil, proc.ErrRegistration
	}
	client, err := enqueue.NewInserter()
	if err != nil {
		return nil, err
	}
	if err := extra.Require(func(ctx context.Context) error {
		start := time.Now()
		err := postgres.CheckTargetQuery(ctx, pool, "SELECT "+mailenqueue.AccessSQL)
		return (postgres.Observer{Pool: pool, Message: "mail producer"}).Observe(ctx, "delivery", start, err)
	}); err != nil {
		return nil, err
	}
	return func(ctx context.Context, tx pgx.Tx, input T) error {
		created, err := mailenqueue.RecordTx(ctx, tx, client, spec(input, time.Now().UTC()))
		if err != nil {
			return err
		}
		if !created {
			return postgres.ErrTarget
		}
		return nil
	}, nil
}
