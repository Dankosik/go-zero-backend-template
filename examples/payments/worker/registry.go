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

// ResolveMaxWorkers applies the payment queue default and checks the configured limit.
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

// CheckStartupAccess checks payment access and then sink access within one five-second budget.
// It returns the first error. Callers must supply the access check for their settlement sink.
func CheckStartupAccess(ctx context.Context, pool *pgxpool.Pool, checkSink func(context.Context, *pgxpool.Pool) error) error {
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := CheckAccess(startup, pool); err != nil {
		return err
	}
	return checkSink(startup, pool)
}

// NewRegistry registers settlement and inquiry jobs with the same gateway and settlement sink.
// The concurrency passed by a command must be resolved by ResolveMaxWorkers.
func NewRegistry(maxWorkers int, worker *Worker) *jobs.Registry {
	r := jobs.NewRegistry()
	r.SetStopBudget(6*time.Second, 8*time.Second)
	jobs.Register(r, payenqueue.Queue, maxWorkers, worker)
	jobs.Register(r, payenqueue.Queue, maxWorkers, river.WorkFunc(worker.reconcile))
	registerReconciliationSchedule(r)
	return r
}

// RegisterMaintenance lets a relay lead scheduling without polling payments.
func RegisterMaintenance(r *jobs.Registry) {
	jobs.RegisterMaintenance[payenqueue.Args](r)
	jobs.RegisterMaintenance[ReconcileArgs](r)
	registerReconciliationSchedule(r)
}

func registerReconciliationSchedule(r *jobs.Registry) {
	// One inquiry per tick fits the worker's existing per-job call budget.
	jobs.RegisterPeriodic[ReconcileArgs](r, payenqueue.Queue, time.Minute)
}
