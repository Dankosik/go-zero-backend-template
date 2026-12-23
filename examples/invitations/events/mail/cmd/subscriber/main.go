package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/proc"

	"example.com/backend/examples/invitations/events/contract"
	"example.com/backend/examples/invitations/events/mail/subscriber"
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
	if cfg.LogicalConsumer == "" || strings.TrimSpace(cfg.LogicalConsumer) != cfg.LogicalConsumer ||
		cfg.Durable == "" || strings.TrimSpace(cfg.Durable) != cfg.Durable ||
		cfg.Generation == "" || strings.TrimSpace(cfg.Generation) != cfg.Generation {
		return subscriber.ErrConfig
	}
	var telCfg telemetry.Config
	if cfg.Telemetry != nil {
		telCfg = *cfg.Telemetry
	}
	tel, err := telemetry.Start(ctx, "mail-subscriber", telCfg)
	if err != nil {
		return err
	}
	defer func() { _ = tel.Shutdown(500 * time.Millisecond) }() //nolint:contextcheck // detached telemetry flush during shutdown

	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(startup, "mail", cfg.Postgres)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	stopPoolMetrics := postgres.ObservePool(pool, "worker")
	defer stopPoolMetrics()
	defer pool.Close()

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
	sub, err := client.Bind(startup, contract.Stream, cfg.Durable, contract.Created.Subject, inbox.HandlerBudget)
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
	return subscriber.Run(ctx, pool, sub, cfg.LogicalConsumer, cfg.Generation)
}

func main() {
	os.Exit(runMain())
}

func runMain() int {
	ctx, stop := local.WorkerContext(4 * time.Second)
	defer stop()
	wrapped := proc.AddWrapUpListener(func() {
		logx.Info("mail_subscriber_stopping")
	})
	select {
	case <-proc.Done():
		return 0
	default:
	}
	file := flag.String("f", "examples/invitations/events/mail/cmd/subscriber/subscriber.yaml", "subscriber configuration")
	flag.Parse()
	if flag.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "mail subscriber failed", subscriber.ErrConfig)
		return 1
	}
	var cfg Config
	if err := local.LoadWithOptional(*file, &cfg); err != nil {
		fmt.Fprintln(os.Stderr, "mail subscriber failed", subscriber.ErrConfig)
		return 1
	}
	err := run(ctx, cfg)
	if ctx.Err() != nil {
		wrapped()
	}
	if err != nil {
		reason := "mail_subscriber_failed"
		switch {
		case errors.Is(err, subscriber.ErrConfig), errors.Is(err, postgres.ErrConfig),
			errors.Is(err, jetstream.ErrConfig), errors.Is(err, telemetry.ErrConfig):
			reason = subscriber.ErrConfig.Error()
		case errors.Is(err, subscriber.ErrAccess):
			reason = subscriber.ErrAccess.Error()
		case errors.Is(err, jetstream.ErrUnavailable), errors.Is(err, jetstream.ErrConsumer):
			reason = err.Error()
		}
		fmt.Fprintln(os.Stderr, "mail subscriber failed", reason)
		return 1
	}
	logx.Info("mail_subscriber_drained")
	return 0
}
