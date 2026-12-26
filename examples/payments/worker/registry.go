package payworker

import (
	"cmp"
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/internal/platform/jobs"
)

func ResolveMaxWorkers(configured int) (int, error) {
	const (
		defaultMaxWorkers = 2
		maxWorkersLimit   = 10
	)
	if configured < 0 || configured > maxWorkersLimit {
		return 0, jobs.ErrConfig
	}
	return cmp.Or(configured, defaultMaxWorkers), nil
}

func CheckEventsMode(ctx context.Context, pool *pgxpool.Pool) error {
	return checkMode(ctx, pool, "events")
}

func checkMode(ctx context.Context, pool *pgxpool.Pool, mode string) error {
	if pool == nil {
		return jobs.ErrAccess
	}
	var ok bool
	err := pool.QueryRow(ctx, `SELECT (SELECT mode FROM app.settlement_mode) = $1
		AND NOT has_any_column_privilege('app.settlement_mode', 'INSERT,UPDATE')
		AND NOT has_table_privilege('app.settlement_mode', 'DELETE,TRUNCATE')`, mode).Scan(&ok)
	if err != nil || !ok {
		return jobs.ErrAccess
	}
	return nil
}

func LocalWorker(ctx context.Context, pool *pgxpool.Pool, maxWorkers int, gateway Gateway) (*jobs.Registry, error) {
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := checkMode(startup, pool, "local"); err != nil {
		return nil, err
	}
	if err := CheckFactAccess(startup, pool); err != nil {
		return nil, err
	}
	return registerWorker(startup, jobs.NewRegistry(), maxWorkers, &Worker{Pool: pool, Gateway: gateway, OnSettledTx: RecordFactTx})
}

func EventsWorker(ctx context.Context, pool *pgxpool.Pool, maxWorkers int, gateway Gateway,
	publication func(context.Context, *pgxpool.Pool, *jobs.Registry) (OnSettledTx, error),
) (*jobs.Registry, error) {
	if publication == nil {
		return nil, jobs.ErrRegistry
	}
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := CheckEventsMode(startup, pool); err != nil {
		return nil, err
	}
	r := jobs.NewRegistry()
	onSettled, err := publication(startup, pool, r)
	if err != nil {
		return nil, err
	}
	return registerWorker(startup, r, maxWorkers, &Worker{Pool: pool, Gateway: gateway, OnSettledTx: onSettled})
}

func registerWorker(ctx context.Context, r *jobs.Registry, maxWorkers int, worker *Worker) (*jobs.Registry, error) {
	if err := CheckAccess(ctx, worker.Pool); err != nil {
		return nil, err
	}
	r.SetStopBudget(6*time.Second, 8*time.Second)
	jobs.Register(r, payenqueue.Queue, maxWorkers, worker)
	jobs.Register(r, payenqueue.Queue, maxWorkers, river.WorkFunc(worker.reconcile))
	registerReconciliationSchedule(r)
	return r, nil
}

func RegisterMaintenance(r *jobs.Registry) {
	jobs.RegisterMaintenance[payenqueue.Args](r)
	jobs.RegisterMaintenance[ReconcileArgs](r)
	registerReconciliationSchedule(r)
}

func registerReconciliationSchedule(r *jobs.Registry) {
	jobs.RegisterPeriodic[ReconcileArgs](r, payenqueue.Queue, time.Minute)
}
