package payworker

import (
	"cmp"
	"time"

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

// NewRegistry registers the payment settlement worker with the payment queue and stop budget.
// The concurrency passed by a command must be resolved by ResolveMaxWorkers.
func NewRegistry(maxWorkers int, worker river.Worker[payenqueue.Args]) *jobs.Registry {
	r := jobs.NewRegistry()
	r.SetStopBudget(6*time.Second, 8*time.Second)
	jobs.Register(r, payenqueue.Queue, maxWorkers, worker)
	return r
}
