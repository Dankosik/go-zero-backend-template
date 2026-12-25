package mailworker

import (
	"cmp"
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
)

const startupAccessTimeout = 5 * time.Second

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

// Run validates w and starts River until ctx cancels. Zero maxWorkers selects
// one worker. If checkSource is supplied, it runs before the mail privilege
// check within the same five-second budget.
func Run(ctx context.Context, w *Worker, maxWorkers int, checkSource func(context.Context, *pgxpool.Pool) error) error {
	if maxWorkers < 0 {
		return jobs.ErrRegistry
	}
	if err := w.ValidateWorker(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	startup, cancel := context.WithTimeout(ctx, startupAccessTimeout)
	var err error
	if checkSource != nil {
		err = checkSource(startup, w.Pool)
	}
	if err == nil {
		err = CheckAccess(startup, w.Pool)
	}
	cancel()
	if err != nil {
		return cmp.Or(ctx.Err(), err)
	}
	return jobs.Run(ctx, w.Pool, NewRegistry(w, maxWorkers))
}
