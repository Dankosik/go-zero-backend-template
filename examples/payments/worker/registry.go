package payworker

import (
	"cmp"
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/internal/paymentstate"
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

func LocalWorker(ctx context.Context, pool *pgxpool.Pool, maxWorkers int, gateway Gateway) (*jobs.Registry, error) {
	if maxWorkers < 1 || gateway == nil {
		return nil, jobs.ErrRegistry
	}
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := checkMode(startup, pool, paymentstate.SettlementLocal); err != nil {
		return nil, err
	}
	if err := CheckFactAccess(startup, pool); err != nil {
		return nil, err
	}
	return registerWorker(startup, maxWorkers, &Worker{Pool: pool, Gateway: gateway, OnSettledTx: RecordFactTx})
}

func EventsWorker(ctx context.Context, pool *pgxpool.Pool, maxWorkers int, gateway Gateway,
	publication func(context.Context, *pgxpool.Pool) (OnSettledTx, error),
) (*jobs.Registry, error) {
	if publication == nil || maxWorkers < 1 || gateway == nil {
		return nil, jobs.ErrRegistry
	}
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := CheckEventsMode(startup, pool); err != nil {
		return nil, err
	}
	onSettled, err := publication(startup, pool)
	if err != nil {
		return nil, err
	}
	return registerWorker(startup, maxWorkers, &Worker{Pool: pool, Gateway: gateway, OnSettledTx: onSettled})
}

func registerWorker(ctx context.Context, maxWorkers int, worker *Worker) (*jobs.Registry, error) {
	if err := worker.ValidateWorker(); err != nil {
		return nil, err
	}
	if err := CheckAccess(ctx, worker.Pool); err != nil {
		return nil, err
	}
	r := jobs.NewRegistry()
	r.SetStopBudget(6*time.Second, 8*time.Second)
	jobs.Register(r, payenqueue.Queue, maxWorkers, worker)
	jobs.Register(r, payenqueue.Queue, maxWorkers, river.WorkFunc(worker.settlement().reconcile))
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
