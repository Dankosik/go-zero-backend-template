package jobs

import (
	"context"
	"errors"
	"io"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	local "example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/worker"
)

// Config is the default YAML configuration shape for a standalone River job worker.
type Config struct {
	Postgres  postgres.Config   `yaml:"Postgres"`
	Telemetry *telemetry.Config `yaml:"Telemetry"`
}

// NoTelemetry disables optional telemetry selection on Command configurations without a Telemetry block.
func NoTelemetry[C any](*C) *telemetry.Config { return nil }

// Command configures a standalone River job worker CLI backed by configuration type C.
type Command[C any] struct {
	Owner      string
	ConfigFile string
	Postgres   func(*C) postgres.Config
	Telemetry  func(*C) *telemetry.Config
	Run        func(context.Context, *pgxpool.Pool, C) error
}

// Main runs a River job worker process using the standard Config shape.
func Main(owner, configFile string, run func(context.Context, *pgxpool.Pool) error) {
	var runCfg func(context.Context, *pgxpool.Pool, Config) error
	if run != nil {
		runCfg = func(ctx context.Context, pool *pgxpool.Pool, _ Config) error { return run(ctx, pool) }
	}
	Command[Config]{
		Owner:      owner,
		ConfigFile: configFile,
		Postgres:   func(c *Config) postgres.Config { return c.Postgres },
		Telemetry:  func(c *Config) *telemetry.Config { return c.Telemetry },
		Run:        runCfg,
	}.Main()
}

// Main runs the configured job worker CLI until signaled or failed.
func (c Command[C]) Main() {
	worker.Main(c.execute)
}

func (c Command[C]) execute(ctx context.Context, args []string, stderr io.Writer) int {
	var err error
	if c.Postgres == nil || c.Telemetry == nil || c.Run == nil {
		err = ErrRegistry
	} else if file, flagErr := local.ParseConfigFlag(c.Owner+"-jobs", c.ConfigFile, args); flagErr != nil {
		err = ErrConfig
	} else {
		err = c.serve(ctx, file)
	}
	return worker.ReportFailure(stderr, c.Owner+" jobs", err, func(e error) string {
		if errors.Is(e, ErrConfig) || errors.Is(e, postgres.ErrConfig) || errors.Is(e, telemetry.ErrConfig) {
			return ErrConfig.Error()
		}
		return StartupReason(e)
	})
}

func (c Command[C]) serve(ctx context.Context, file string) error {
	if c.Postgres == nil || c.Telemetry == nil || c.Run == nil {
		return ErrRegistry
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var cfg C
	if err := local.Load(file, &cfg); err != nil {
		return ErrConfig
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return worker.Run(ctx, worker.Options{
		Owner:       c.Owner,
		ServiceName: c.Owner + "-jobs",
		Postgres:    c.Postgres(&cfg),
		Telemetry:   c.Telemetry(&cfg),
	}, func(runCtx context.Context, pool *pgxpool.Pool) error {
		return c.Run(runCtx, pool, cfg)
	})
}
