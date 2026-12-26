package payworker

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry"
)

type WorkerConfig struct {
	Postgres   postgres.Config   `yaml:"Postgres"`
	MaxWorkers int               `yaml:"MaxWorkers"`
	Telemetry  *telemetry.Config `yaml:"Telemetry"`
}

func (c WorkerConfig) Validate() error {
	_, err := ResolveMaxWorkers(c.MaxWorkers)
	return err
}

func WorkerCommand(configFile string, assemble func(context.Context, *pgxpool.Pool, int, Gateway) (*jobs.Registry, error)) jobs.Command[WorkerConfig] {
	if assemble == nil {
		return jobs.Command[WorkerConfig]{}
	}
	return jobs.Command[WorkerConfig]{
		Owner:      "payments",
		ConfigFile: configFile,
		Postgres:   func(c *WorkerConfig) postgres.Config { return c.Postgres },
		Telemetry:  func(c *WorkerConfig) *telemetry.Config { return c.Telemetry },
		Run: func(ctx context.Context, pool *pgxpool.Pool, cfg WorkerConfig) error {
			maxWorkers, err := ResolveMaxWorkers(cfg.MaxWorkers)
			if err != nil {
				return err
			}
			r, err := assemble(ctx, pool, maxWorkers, DemoGateway{})
			if err != nil {
				return err
			}
			return jobs.Run(ctx, pool, r)
		},
	}
}
