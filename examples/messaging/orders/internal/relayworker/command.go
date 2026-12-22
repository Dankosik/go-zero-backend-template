package relayworker

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"example.com/backend/examples/messaging/orders/internal/obligation"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
)

type config struct {
	Postgres  postgres.Config
	JetStream jetstream.Config
}

var errConfig = errors.New("worker_config_invalid")

type registration func(*relay.Worker) *jobs.Registry

func Main(register registration) {
	ctx, stop := local.WorkerContext(5 * time.Second)
	file := flag.String("f", "examples/messaging/orders/etc/orders-worker.yaml", "worker configuration")
	flag.Parse()
	err, drainErr := run(ctx, *file, register)
	stop()
	if err != nil {
		reason := jobs.StartupReason(err)
		switch {
		case errors.Is(err, errConfig), errors.Is(err, postgres.ErrConfig), errors.Is(err, jetstream.ErrConfig):
			reason = errConfig.Error()
		case errors.Is(err, jetstream.ErrUnavailable):
			reason = "jetstream_unavailable"
		}
		fmt.Fprintln(os.Stderr, "orders worker failed", reason)
	}
	if drainErr != nil {
		fmt.Fprintln(os.Stderr, "orders worker failed", jetstream.ErrDrain)
	}
	if err != nil || drainErr != nil {
		os.Exit(1)
	}
}

func run(ctx context.Context, file string, register registration) (err, drainErr error) {
	defer local.StartWorkerTrace("orders-worker")()
	var c config
	if err := local.Load(file, &c); err != nil {
		return errConfig, nil
	}
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(startup, "orders", c.Postgres)
	if err != nil {
		return err, nil
	}
	defer pool.Close()
	if err := obligation.CheckAccess(startup, pool); err != nil {
		return jobs.ErrAccess, nil
	}
	client, err := jetstream.Open(startup, c.JetStream)
	if err != nil {
		return err, nil
	}
	defer func() {
		drain, stop := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer stop()
		drainErr = client.Drain(drain)
	}()
	worker := &relay.Worker{
		Authorize: func(ctx context.Context, jobID int64, pub outbox.PublishEventV1) error {
			return obligation.Check(ctx, pool, jobID, pub)
		},
		Publish: client.Publish,
	}
	err = jobs.Run(ctx, pool, register(worker))
	if errors.Is(err, jobs.ErrDrainTimeout) {
		fmt.Fprintln(os.Stderr, jobs.ErrDrainTimeout)
		os.Exit(1) //nolint:gocritic // exitAfterDefer: exit immediately on drain timeout without closing resources still in use
	}
	return err, nil
}
