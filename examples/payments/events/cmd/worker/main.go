package main

import (
	"cmp"
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/payments/events/jobregistry"
	"example.com/backend/examples/payments/events/outcome"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry"
)

const (
	defaultMaxWorkers = 2
	maxWorkersLimit   = 10
)

type Config struct {
	Postgres   postgres.Config   `yaml:"Postgres"`
	MaxWorkers int               `yaml:"MaxWorkers"`
	Telemetry  *telemetry.Config `yaml:"Telemetry"`
}

func runWithConfig(ctx context.Context, pool *pgxpool.Pool, cfg Config) error {
	if cfg.MaxWorkers < 0 || cfg.MaxWorkers > maxWorkersLimit {
		return jobs.ErrConfig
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
	// Real products plug their payment SDK adapter implementing payworker.Gateway here.
	r := jobregistry.PaymentWorker(cmp.Or(cfg.MaxWorkers, defaultMaxWorkers), &payworker.Worker{
		Pool:        pool,
		Gateway:     payworker.DemoGateway{},
		OnSettledTx: onSettled,
	})
	return jobs.Run(ctx, pool, r)
}

func main() {
	jobs.Command[Config]{
		Owner:      "payments",
		ConfigFile: "examples/payments/events/cmd/worker/worker.yaml",
		Postgres:   func(c *Config) postgres.Config { return c.Postgres },
		Telemetry:  func(c *Config) *telemetry.Config { return c.Telemetry },
		Run:        runWithConfig,
	}.Main()
}
