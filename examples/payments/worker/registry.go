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

func CheckStartupAccess(ctx context.Context, pool *pgxpool.Pool, checkSink func(context.Context, *pgxpool.Pool) error) error {
	if checkSink == nil {
		return jobs.ErrRegistry
	}
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := CheckAccess(startup, pool); err != nil {
		return err
	}
	err := checkSink(startup, pool)
	return cmp.Or(startup.Err(), err)
}

func NewRegistry(maxWorkers int, worker *Worker) *jobs.Registry {
	r := jobs.NewRegistry()
	r.SetStopBudget(6*time.Second, 8*time.Second)
	jobs.Register(r, payenqueue.Queue, maxWorkers, worker)
	jobs.Register(r, payenqueue.Queue, maxWorkers, river.WorkFunc(worker.reconcile))
	registerReconciliationSchedule(r)
	return r
}

func RegisterMaintenance(r *jobs.Registry) {
	jobs.RegisterMaintenance[payenqueue.Args](r)
	jobs.RegisterMaintenance[ReconcileArgs](r)
	registerReconciliationSchedule(r)
}

func registerReconciliationSchedule(r *jobs.Registry) {
	jobs.RegisterPeriodic[ReconcileArgs](r, payenqueue.Queue, time.Minute)
}
