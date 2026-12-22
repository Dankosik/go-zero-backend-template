//go:build integration

package main

import (
	"context"
	"os"

	"github.com/riverqueue/river"

	"example.com/backend/examples/messaging/orders/internal/expiry"
	"example.com/backend/examples/messaging/orders/internal/expiryworker"
	"example.com/backend/examples/messaging/orders/internal/jobregistry"
	"example.com/backend/internal/platform/jobs"
)

func main() {
	expiryworker.Main(func(worker river.Worker[expiry.DraftExpiryCheck]) *jobs.Registry {
		return jobregistry.Local(river.WorkFunc(func(ctx context.Context, job *river.Job[expiry.DraftExpiryCheck]) error {
			if job.Attempt == 1 && os.Getenv("EXPIRY_HOLD_FIRST") == "1" {
				<-ctx.Done()
				return ctx.Err()
			}
			return worker.Work(ctx, job)
		}))
	})
}
