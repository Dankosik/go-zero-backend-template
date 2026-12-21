package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/local"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/adoption/testdata/messaging/services/orders/internal/expiry"
	"example.com/backend/tests/adoption/testdata/messaging/services/orders/internal/expiryworker"
	"example.com/backend/tests/adoption/testdata/messaging/services/orders/internal/jobregistry"
)

func main() {
	ctx, stop := local.WorkerContext(4 * time.Second)
	defer stop()
	file := flag.String("f", "services/orders/etc/orders-jobs.yaml", "worker configuration")
	flag.Parse()
	if err := run(ctx, *file); err != nil {
		reason := jobs.StartupReason(err)
		if errors.Is(err, postgres.ErrConfig) {
			reason = "worker_config_invalid"
		}
		fmt.Fprintln(os.Stderr, "orders jobs failed", reason)
		os.Exit(1)
	}
}

func run(ctx context.Context, file string) error {
	defer local.StartWorkerTrace("orders-jobs")()
	var c struct{ Postgres postgres.Config }
	if err := local.Load(file, &c); err != nil {
		return postgres.ErrConfig
	}
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(startup, "orders", c.Postgres)
	if err != nil {
		return err
	}
	defer pool.Close()
	worker := &expiryworker.Worker{Pool: pool}
	if err := worker.CheckPermissions(startup); err != nil {
		return jobs.ErrAccess
	}
	registry := jobregistry.Local(river.WorkFunc(func(ctx context.Context, job *river.Job[expiry.DraftExpiryCheck]) error {
		if job.Attempt == 1 && os.Getenv("EXPIRY_HOLD_FIRST") == "1" {
			<-ctx.Done()
			return ctx.Err()
		}
		return worker.Work(ctx, job)
	}))
	err = jobs.Run(ctx, pool, registry)
	if errors.Is(err, jobs.ErrDrainTimeout) {
		fmt.Fprintln(os.Stderr, jobs.ErrDrainTimeout)
		os.Exit(1)
	}
	return err
}
