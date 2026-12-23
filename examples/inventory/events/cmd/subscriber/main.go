package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/proc"

	"example.com/backend/examples/inventory/events/subscriber"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/telemetry"
)

type Config struct {
	Postgres        postgres.Config
	JetStream       jetstream.Config
	LogicalConsumer string
	Durable         string
	Generation      string
	Telemetry       *telemetry.Config
}

func run(ctx context.Context, cfg Config) (err error) {
	principal := subscriber.ServicePrincipal(cfg.LogicalConsumer)
	if principal == uuid.Nil || strings.TrimSpace(cfg.Durable) == "" || strings.TrimSpace(cfg.Generation) == "" {
		return subscriber.ErrConfig
	}
	var telCfg telemetry.Config
	if cfg.Telemetry != nil {
		telCfg = *cfg.Telemetry
	}
	tel, err := telemetry.Start(ctx, "inventory-subscriber", telCfg)
	if err != nil {
		return err
	}
	defer func() { _ = tel.Shutdown(500 * time.Millisecond) }() //nolint:contextcheck // detached telemetry flush during shutdown

	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(startup, "inventory", cfg.Postgres)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	defer pool.Close()
	stopPoolMetrics := postgres.ObservePool(pool, "worker")
	defer stopPoolMetrics()

	client, err := jetstream.Open(startup, cfg.JetStream)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	defer func() {
		drain, stop := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer stop()
		err = errors.Join(err, client.Drain(drain))
	}()
	sub, err := client.Bind(startup, subscriber.Stream, cfg.Durable, subscriber.PaymentOutcome.Subject, inbox.HandlerBudget)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	cancel()
	if ctx.Err() != nil {
		return nil
	}
	return subscriber.Run(ctx, pool, sub, cfg.LogicalConsumer, cfg.Generation, principal, subscriber.AuthorizePrincipal(principal))
}

func errorReason(err error) string {
	switch {
	case errors.Is(err, subscriber.ErrConfig), errors.Is(err, postgres.ErrConfig),
		errors.Is(err, jetstream.ErrConfig), errors.Is(err, telemetry.ErrConfig):
		return subscriber.ErrConfig.Error()
	case errors.Is(err, subscriber.ErrAccess):
		return subscriber.ErrAccess.Error()
	case errors.Is(err, jetstream.ErrConsumer):
		return jetstream.ErrConsumer.Error()
	case errors.Is(err, jetstream.ErrUnavailable):
		return jetstream.ErrUnavailable.Error()
	case errors.Is(err, jetstream.ErrDrain):
		return jetstream.ErrDrain.Error()
	default:
		return "inventory_subscriber_failed"
	}
}

func execute(
	ctx context.Context,
	stop context.CancelFunc,
	done <-chan struct{},
	wrapped func(),
	file string,
	extraArgs int,
	runFn func(context.Context, Config) error,
	stderr io.Writer,
) int {
	defer stop()
	select {
	case <-done:
		return 0
	default:
	}
	if extraArgs != 0 {
		_, _ = fmt.Fprintln(stderr, "inventory subscriber failed", subscriber.ErrConfig)
		return 1
	}
	var cfg Config
	if err := local.LoadWithOptional(file, &cfg); err != nil {
		_, _ = fmt.Fprintln(stderr, "inventory subscriber failed", subscriber.ErrConfig)
		return 1
	}
	err := runFn(ctx, cfg)
	if ctx.Err() != nil && wrapped != nil {
		wrapped()
	}
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "inventory subscriber failed", errorReason(err))
		return 1
	}
	logx.Info("inventory_subscriber_drained")
	return 0
}

func runMain() int {
	file := flag.String("f", "examples/inventory/events/cmd/subscriber/subscriber.yaml", "subscriber configuration")
	flag.Parse()
	ctx, stop := local.WorkerContext(4 * time.Second)
	wrapped := proc.AddWrapUpListener(func() {
		logx.Info("inventory_subscriber_stopping")
	})
	return execute(ctx, stop, proc.Done(), wrapped, *file, flag.NArg(), run, os.Stderr)
}

func main() {
	os.Exit(runMain())
}
