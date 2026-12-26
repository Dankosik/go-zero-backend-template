package jobs

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/worker"
)

var (
	ErrConfig       = enqueue.ErrConfig
	ErrRegistry     = enqueue.ErrRegistry
	ErrUnknownKind  = errors.New("job_kind_unregistered")
	ErrDrainTimeout = worker.ErrDrainTimeout
	ErrAccess       = enqueue.ErrAccess

	errStartup = errors.New("job_startup_failed")
)

func StartupReason(err error) string {
	switch {
	case errors.Is(err, ErrConfig), errors.Is(err, worker.ErrConfig):
		return ErrConfig.Error()
	case errors.Is(err, ErrRegistry):
		return ErrRegistry.Error()
	case errors.Is(err, ErrUnknownKind):
		return "job_kind_unregistered, restore a worker with compatible job decoders before retrying"
	case errors.Is(err, ErrAccess):
		return ErrAccess.Error()
	case errors.Is(err, ErrDrainTimeout):
		return ErrDrainTimeout.Error()
	case errors.Is(err, context.Canceled):
		return "startup_canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "startup_timeout"
	default:
		return errStartup.Error()
	}
}

const (
	retainIndefinitely time.Duration = -1
	softStopTimeout                  = time.Second
	drainTimeout                     = 3 * time.Second
)

func CheckAccess(ctx context.Context, pool *pgxpool.Pool, query string, args ...any) error {
	if pool == nil {
		return ErrAccess
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	err := postgres.CheckPredicate(ctx, pool, query, args...)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if pg, ok := errors.AsType[*pgconn.PgError](err); ok && pg.Code == pgerrcode.InsufficientPrivilege {
		return ErrAccess
	}
	if errors.Is(err, postgres.ErrTarget) {
		return ErrAccess
	}
	return err
}

const workerAccessSQL = `has_table_privilege('app.river_job', 'SELECT')
		AND has_table_privilege('app.river_job', 'DELETE')
		AND (SELECT bool_and(has_column_privilege('app.river_job', col, 'UPDATE'))
			FROM unnest(ARRAY['state','attempt','attempted_at','attempted_by',
				'errors','finalized_at','metadata','scheduled_at']) AS col)
		AND has_table_privilege('app.river_queue', 'SELECT')
		AND has_table_privilege('app.river_queue', 'INSERT')
		AND has_table_privilege('app.river_queue', 'DELETE')
		AND has_column_privilege('app.river_queue', 'updated_at', 'UPDATE')
		AND has_table_privilege('app.river_leader', 'SELECT')
		AND (SELECT bool_and(has_column_privilege('app.river_leader', col, 'INSERT'))
			FROM unnest(ARRAY['leader_id','elected_at','expires_at']) AS col)
		AND has_column_privilege('app.river_leader', 'expires_at', 'UPDATE')
		AND has_table_privilege('app.river_leader', 'DELETE')
		AND has_function_privilege('app.river_job_state_in_bitmask(bit, app.river_job_state)', 'EXECUTE')`

func CheckWorkerAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if pool == nil {
		return ErrAccess
	}
	var allowed bool
	err := pool.QueryRow(ctx, "SELECT "+workerAccessSQL).Scan(&allowed)
	if err != nil {
		return err
	}
	if !allowed {
		return ErrAccess
	}
	return nil
}

func Run(ctx context.Context, pool *pgxpool.Pool, r *Registry) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r == nil || r.invalid || len(r.queues) == 0 {
		return ErrRegistry
	}
	softStop, drain := softStopTimeout, drainTimeout
	if r.softStop != 0 || r.drain != 0 {
		if r.softStop <= 0 || r.drain <= r.softStop {
			return ErrRegistry
		}
		softStop, drain = r.softStop, r.drain
	}
	client, err := r.newClient(pool, softStop)
	if err != nil {
		return err
	}
	if err := r.checkDatabase(ctx, pool); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := client.Start(ctx); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return errStartup
	}
	var stopErr error
	if startErr := ctx.Err(); startErr != nil {
		stopErr = startErr
	} else {
		select {
		case <-client.Stopped():
			return nil
		case <-ctx.Done():
		}
	}
	timer := time.NewTimer(drain)
	defer timer.Stop()
	select {
	case <-client.Stopped():
		return stopErr
	case <-timer.C:
		return ErrDrainTimeout
	}
}

func (r *Registry) checkDatabase(ctx context.Context, pool *pgxpool.Pool) error {
	var unknown, allowed bool
	if err := pool.QueryRow(ctx, `SELECT EXISTS (
		SELECT FROM app.river_job WHERE kind <> ALL($1::text[])
	), (`+workerAccessSQL+`) AND (NOT $2::boolean OR (`+enqueue.InsertAccess+`))`,
		slices.Collect(maps.Keys(r.queueByKind)), len(r.periodic) > 0).Scan(&unknown, &allowed); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if pg, ok := errors.AsType[*pgconn.PgError](err); ok && pg.Code == pgerrcode.InsufficientPrivilege {
			return ErrAccess
		}
		return errStartup
	}
	if unknown {
		return ErrUnknownKind
	}
	if !allowed {
		return ErrAccess
	}
	return nil
}

func (r *Registry) newClient(pool *pgxpool.Pool, softStop time.Duration) (*river.Client[pgx.Tx], error) {
	workers := river.NewWorkers()
	for _, add := range r.add {
		if err := add(workers); err != nil {
			return nil, ErrRegistry
		}
	}
	for _, check := range r.checks {
		if check() != nil {
			return nil, ErrRegistry
		}
	}
	client, err := river.NewClient(riverpgxv5.New(pool), &river.Config{
		Schema:                      "app",
		Logger:                      slog.New(slog.DiscardHandler),
		MaxAttempts:                 enqueue.MaxAttempts,
		JobTimeout:                  10 * time.Second,
		RescueStuckJobsAfter:        time.Minute,
		SoftStopTimeout:             softStop,
		CancelledJobRetentionPeriod: retainIndefinitely,
		DiscardedJobRetentionPeriod: retainIndefinitely,
		CompletedJobRetentionPeriod: 7 * 24 * time.Hour,
		ReindexerIndexNames:         []string{},
		FetchOnlyKnownKinds:         true,
		Workers:                     workers,
		Queues:                      maps.Clone(r.queues),
		Plugins:                     []rivertype.Plugin{enqueue.TracePlugin(), attemptMiddleware()},
	})
	if err != nil {
		return nil, ErrRegistry
	}
	if _, err := client.PeriodicJobs().AddManySafely(r.periodic); err != nil {
		return nil, ErrRegistry
	}
	return client, nil
}
