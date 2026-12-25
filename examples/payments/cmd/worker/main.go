package main

import (
	"context"
	"math"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/httpprovider"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry"
)

const maxDurationMillis = math.MaxInt64 / int64(time.Millisecond)

type Config struct {
	Postgres                 postgres.Config
	Provider                 httpprovider.Config
	Telemetry                *telemetry.Config
	DispatchSettleWaitMillis int64 `json:",optional" yaml:"DispatchSettleWaitMillis"`
	MaxDispatchAttempts      int64 `json:",optional" yaml:"MaxDispatchAttempts"`
}

func (c Config) dispatchSettleWait() (time.Duration, error) {
	if c.DispatchSettleWaitMillis < 0 || c.DispatchSettleWaitMillis > maxDurationMillis || c.MaxDispatchAttempts < 0 {
		return 0, jobs.ErrConfig
	}
	return time.Duration(c.DispatchSettleWaitMillis) * time.Millisecond, nil
}

func runWithConfig(ctx context.Context, pool *pgxpool.Pool, cfg Config) error {
	settleWait, err := cfg.dispatchSettleWait()
	if err != nil {
		return err
	}
	client, err := httpprovider.New(cfg.Provider)
	if err != nil {
		return err
	}
	defer client.CloseIdleConnections()
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	err = payworker.CheckAccess(startup, pool)
	if err == nil {
		err = payworker.CheckFactAccess(startup, pool)
	}
	cancel()
	if err != nil {
		return err
	}
	r := jobs.NewRegistry()
	r.SetStopBudget(payworker.DefaultSoftStop, payworker.DefaultDrain)
	jobs.Register(r, payenqueue.Queue, cfg.Provider.WorkerLimit(), &payworker.Worker{
		Pool:                pool,
		Provider:            client,
		OnSettledTx:         payworker.RecordFactTx,
		CallTimeout:         client.Timeout(),
		DispatchSettleWait:  settleWait,
		MaxDispatchAttempts: cfg.MaxDispatchAttempts,
	})
	return jobs.Run(ctx, pool, r)
}

func main() {
	jobs.Command[Config]{
		Owner:        "payments",
		ConfigFile:   "examples/payments/cmd/worker/worker.yaml",
		ShutdownWait: payworker.DefaultShutdown,
		Postgres:     func(c *Config) postgres.Config { return c.Postgres },
		Telemetry:    func(c *Config) *telemetry.Config { return c.Telemetry },
		Run:          runWithConfig,
	}.Main()
}
