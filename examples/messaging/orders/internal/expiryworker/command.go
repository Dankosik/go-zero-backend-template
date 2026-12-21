package expiryworker

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/riverqueue/river"

	"example.com/backend/examples/messaging/orders/internal/expiry"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
)

type registration func(river.Worker[expiry.DraftExpiryCheck]) *jobs.Registry

func Main(register registration) {
	ctx, stop := local.WorkerContext(4 * time.Second)
	defer stop()
	file := flag.String("f", "examples/messaging/orders/etc/orders-jobs.yaml", "worker configuration")
	flag.Parse()
	if err := run(ctx, *file, register); err != nil {
		reason := jobs.StartupReason(err)
		if errors.Is(err, postgres.ErrConfig) {
			reason = "worker_config_invalid"
		}
		fmt.Fprintln(os.Stderr, "orders jobs failed", reason)
		os.Exit(1)
	}
}

func run(ctx context.Context, file string, register registration) error {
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
	worker := &Worker{Pool: pool}
	if err := worker.CheckPermissions(startup); err != nil {
		return jobs.ErrAccess
	}
	err = jobs.Run(ctx, pool, register(worker))
	if errors.Is(err, jobs.ErrDrainTimeout) {
		fmt.Fprintln(os.Stderr, jobs.ErrDrainTimeout)
		os.Exit(1)
	}
	return err
}
