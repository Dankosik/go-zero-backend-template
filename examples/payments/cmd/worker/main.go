package main

import (
	"context"
	"time"

	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/httpprovider"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Config struct {
	Postgres                 postgres.Config
	Provider                 httpprovider.Config
	Telemetry                *telemetry.Config
	DispatchSettleWaitMillis int64 `json:",optional" yaml:"DispatchSettleWaitMillis"` //nolint:staticcheck
	MaxDispatchAttempts      int64 `json:",optional" yaml:"MaxDispatchAttempts"`      //nolint:staticcheck
}

func (c *Config) TelemetryConfig() *telemetry.Config { return c.Telemetry }

func runWithConfig(ctx context.Context, pool *pgxpool.Pool, cfg Config) error {
	client, err := httpprovider.New(cfg.Provider)
	if err != nil {
		return err
	}
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := payworker.CheckAccess(startup, pool); err != nil {
		return err
	}
	if err := payworker.CheckFactAccess(startup, pool); err != nil {
		return err
	}
	r := jobs.NewRegistry()
	r.SetStopBudget(payworker.DefaultSoftStop, payworker.DefaultDrain)
	jobs.Register(r, payenqueue.Queue, cfg.Provider.WorkerLimit(), &payworker.Worker{
		Pool:                pool,
		Provider:            client,
		OnSettledTx:         payworker.RecordFactTx,
		CallTimeout:         client.Timeout(),
		DispatchSettleWait:  time.Duration(cfg.DispatchSettleWaitMillis) * time.Millisecond,
		MaxDispatchAttempts: cfg.MaxDispatchAttempts,
	})
	return jobs.Run(ctx, pool, r)
}

func main() {
	jobs.MainWith("payments", "examples/payments/cmd/worker/worker.yaml", payworker.DefaultShutdown,
		func(c *Config) postgres.Config { return c.Postgres },
		runWithConfig,
	)
}
