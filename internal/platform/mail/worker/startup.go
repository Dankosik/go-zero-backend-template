package mailworker

import (
	"cmp"

	"example.com/backend/internal/platform/jobs"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
)

// ResolveWorkerCount validates a configured mail worker count between 1 and 10.
// Zero selects two workers.
func ResolveWorkerCount(configured int) (int, error) {
	if configured < 0 || configured > 10 {
		return 0, jobs.ErrConfig
	}
	return cmp.Or(configured, 2), nil
}

// NewRegistry registers the mail worker with the standard mail shutdown budgets.
// Zero selects one worker for callers that supply a count directly.
func NewRegistry(w *Worker, maxWorkers int) *jobs.Registry {
	r := jobs.NewRegistry()
	r.SetStopBudget(DefaultSoftStop, DefaultDrain)
	jobs.Register(r, mailenqueue.Queue, cmp.Or(maxWorkers, 1), w)
	return r
}
