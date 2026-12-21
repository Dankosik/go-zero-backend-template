package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/local"
	"example.com/backend/internal/platform/outbox"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/adoption/testdata/messaging/services/orders/internal/expiryworker"
	"example.com/backend/tests/adoption/testdata/messaging/services/orders/internal/obligation"

	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"
)

type config struct {
	Postgres  postgres.Config
	JetStream jetstream.Config
}

var errConfig = errors.New("worker_config_invalid")

func main() {
	ctx, stop := local.WorkerContext(5 * time.Second)
	defer stop()
	file := flag.String("f", "services/orders/etc/orders-worker.yaml", "worker configuration")
	flag.Parse()
	if err := run(ctx, *file); err != nil {
		reason := jobs.StartupReason(err)
		switch {
		case errors.Is(err, errConfig), errors.Is(err, postgres.ErrConfig), errors.Is(err, jetstream.ErrConfig):
			reason = errConfig.Error()
		case errors.Is(err, jetstream.ErrUnavailable):
			reason = "jetstream_unavailable"
		case errors.Is(err, jetstream.ErrDrain):
			reason = "jetstream_drain"
		}
		fmt.Fprintln(os.Stderr, "orders worker failed", reason)
		os.Exit(1)
	}
}

func run(ctx context.Context, file string) (err error) {
	defer local.StartWorkerTrace("orders-worker")()
	var c config
	if err := local.Load(file, &c); err != nil {
		return errConfig
	}
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(startup, "orders", c.Postgres)
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := obligation.CheckAccess(startup, pool); err != nil {
		return jobs.ErrAccess
	}
	client, err := jetstream.Open(startup, c.JetStream)
	if err != nil {
		return err
	}
	defer func() {
		drain, stop := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer stop()
		err = errors.Join(err, client.Drain(drain))
	}()
	worker := &relay.Worker{
		Authorize: func(ctx context.Context, jobID int64, pub outbox.PublishEventV1) error {
			if os.Getenv("RELAY_REVOKE_ORDERS") == "1" {
				return obligation.ErrInvalid
			}
			return obligation.Check(ctx, pool, jobID, pub)
		},
		Publish: func(ctx context.Context, stream string, msg *nats.Msg) (*js.PubAck, error) {
			if err := barrier(ctx, "RELAY_BEFORE_PUBLISH_FILE"); err != nil {
				return nil, err
			}
			ack, err := client.Publish(ctx, stream, msg)
			if err != nil {
				return nil, err
			}
			return ack, barrier(ctx, "RELAY_PUBACK_FILE")
		},
	}
	registry := jobs.NewRegistry()
	jobs.Register(registry, "default", 2, &expiryworker.Worker{Pool: pool})
	jobs.Register(registry, outbox.Queue, 2, worker)
	err = jobs.Run(ctx, pool, registry)
	if errors.Is(err, jobs.ErrDrainTimeout) {
		fmt.Fprintln(os.Stderr, jobs.ErrDrainTimeout)
		os.Exit(1)
	}
	return err
}

func barrier(ctx context.Context, name string) error {
	if path := os.Getenv(name); path != "" {
		if err := os.WriteFile(path, []byte("reached\n"), 0600); err != nil {
			return err
		}
		<-ctx.Done()
		return ctx.Err()
	}
	return nil
}
