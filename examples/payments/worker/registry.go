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

// NewRegistry registers the payment settlement worker with the payment queue and stop budget.
// The concurrency passed by a command must be resolved by ResolveMaxWorkers.
func NewRegistry(maxWorkers int, worker river.Worker[payenqueue.Args]) *jobs.Registry {
	r := jobs.NewRegistry()
	r.SetStopBudget(6*time.Second, 8*time.Second)
	jobs.Register(r, payenqueue.Queue, maxWorkers, worker)
	return r
}
