package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/riverqueue/river"
	"github.com/zeromicro/go-zero/core/conf"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/local"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/adoption/testdata/messaging/services/orders/internal/expiry"
	"example.com/backend/tests/adoption/testdata/messaging/services/orders/internal/expiryworker"
	"example.com/backend/tests/adoption/testdata/messaging/services/orders/internal/jobregistry"
)

func main() {
	file := flag.String("f", "services/orders/etc/orders-jobs.yaml", "worker configuration")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *file); err != nil {
		fmt.Fprintln(os.Stderr, "orders jobs startup or shutdown failed")
		os.Exit(1)
	}
}

func run(ctx context.Context, file string) error {
	defer local.StartWorkerTrace("orders-jobs")()
	var c struct{ Postgres postgres.Config }
	if err := conf.Load(file, &c); err != nil {
		return err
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
		return err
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
		os.Exit(1)
	}
	return err
}
