package expiryworker

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/examples/messaging/orders/internal/expiry"
	"example.com/backend/internal/platform/jobs"
)

func Main(register func(river.Worker[expiry.DraftExpiryCheck]) *jobs.Registry) {
	jobs.Main("orders", "examples/messaging/orders/etc/orders-jobs.yaml", func(ctx context.Context, pool *pgxpool.Pool) error {
		return run(ctx, pool, register)
	})
}

func run(ctx context.Context, pool *pgxpool.Pool, register func(river.Worker[expiry.DraftExpiryCheck]) *jobs.Registry) error {
	if register == nil || pool == nil {
		return jobs.ErrRegistry
	}
	worker := &Worker{Pool: pool}
	return runWith(
		ctx,
		worker.CheckPermissions,
		func(sctx context.Context) error { return jobs.CheckWorkerAccess(sctx, pool) },
		func(rctx context.Context) error { return jobs.Run(rctx, pool, register(worker)) },
	)
}

func runWith(
	ctx context.Context,
	checkPermissions func(context.Context) error,
	checkWorkerAccess func(context.Context) error,
	runJobs func(context.Context) error,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	err := checkPermissions(startup)
	if err == nil {
		err = checkWorkerAccess(startup)
	}
	startupErr := startup.Err()
	cancel()
	if startupErr != nil {
		return startupErr
	}
	if pg, ok := errors.AsType[*pgconn.PgError](err); ok && pg.Code == pgerrcode.InsufficientPrivilege {
		return jobs.ErrAccess
	}
	if err != nil {
		return err
	}
	return runJobs(ctx)
}
