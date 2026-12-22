package main

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/payments/events/jobregistry"
	"example.com/backend/examples/payments/events/outcome"
	"example.com/backend/examples/payments/httpprovider"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry"
)

type Config struct {
	Postgres                 postgres.Config
	Provider                 httpprovider.Config
	Telemetry                *telemetry.Config
	DispatchSettleWaitMillis int64 `json:",optional" yaml:"DispatchSettleWaitMillis"`
	MaxDispatchAttempts      int64 `json:",optional" yaml:"MaxDispatchAttempts"`
}

func (c *Config) TelemetryConfig() *telemetry.Config { return c.Telemetry }

func runWithConfig(ctx context.Context, pool *pgxpool.Pool, cfg Config) error {
	client, err := httpprovider.New(cfg.Provider)
	if err != nil {
		return err
	}
	onSettled, err := outcome.NewOnSettledTx()
	if err != nil {
		return err
	}
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	err = payworker.CheckAccess(startup, pool)
	if err == nil {
		err = outcome.CheckAccess(startup, pool)
	}
	cancel()
	if err != nil {
		return err
	}
	r := jobregistry.PaymentWorker(cfg.Provider.WorkerLimit(), &payworker.Worker{
		Pool:                pool,
		Provider:            client,
		OnSettledTx:         onSettled,
		CallTimeout:         client.Timeout(),
		DispatchSettleWait:  time.Duration(cfg.DispatchSettleWaitMillis) * time.Millisecond,
		MaxDispatchAttempts: cfg.MaxDispatchAttempts,
	})
	return jobs.Run(ctx, pool, r)
}

func main() {
	jobs.MainWith("payments", "examples/payments/events/cmd/worker/worker.yaml", payworker.DefaultShutdown,
		func(c *Config) postgres.Config { return c.Postgres },
		runWithConfig,
	)
}
