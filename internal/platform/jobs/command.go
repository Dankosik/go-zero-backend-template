package jobs

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/telemetry"
)

type postgresOnlyConfig struct {
	Postgres  postgres.Config
	Telemetry *telemetry.Config
}

func (c *postgresOnlyConfig) TelemetryConfig() *telemetry.Config { return c.Telemetry }

func Main(owner, configFile string, run func(context.Context, *pgxpool.Pool) error) {
	MainWith(owner, configFile, 4*time.Second,
		func(c *postgresOnlyConfig) postgres.Config { return c.Postgres },
		func(ctx context.Context, pool *pgxpool.Pool, _ postgresOnlyConfig) error { return run(ctx, pool) })
}

func MainWith[C any](owner, configFile string, shutdownWait time.Duration,
	pg func(*C) postgres.Config,
	run func(context.Context, *pgxpool.Pool, C) error,
) {
	if shutdownWait <= 0 {
		shutdownWait = 4 * time.Second
	}
	ctx, stop := local.WorkerContext(shutdownWait)
	file := flag.String("f", configFile, "worker configuration")
	flag.Parse()
	err := serveWith(ctx, owner, *file, pg, run)
	stop()
	if err != nil {
		reason := StartupReason(err)
		if errors.Is(err, ErrConfig) || errors.Is(err, postgres.ErrConfig) || errors.Is(err, telemetry.ErrConfig) {
			reason = ErrConfig.Error()
		}
		fmt.Fprintln(os.Stderr, owner, "jobs failed", reason)
		os.Exit(1)
	}
}

func serveWith[C any](ctx context.Context, owner, file string,
	pg func(*C) postgres.Config,
	run func(context.Context, *pgxpool.Pool, C) error,
) error {
	if pg == nil || run == nil {
		return ErrRegistry
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var c C
	if err := local.LoadWithOptional(file, &c); err != nil {
		return ErrConfig
	}
	var telCfg telemetry.Config
	if p, ok := any(&c).(interface{ TelemetryConfig() *telemetry.Config }); ok {
		if cfg := p.TelemetryConfig(); cfg != nil {
			telCfg = *cfg
		}
	}
	tel, err := telemetry.Start(ctx, owner+"-jobs", telCfg)
	if err != nil {
		return err
	}
	defer func() { _ = tel.Shutdown(500 * time.Millisecond) }() //nolint:contextcheck // detached telemetry flush during shutdown
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	pool, err := postgres.NewWorkerPool(startup, owner, pg(&c))
	cancel()
	if err != nil {
		return err
	}
	stopPoolMetrics := postgres.ObservePool(pool, "worker")
	defer stopPoolMetrics()
	defer pool.Close()
	err = run(ctx, pool, c)
	if errors.Is(err, ErrDrainTimeout) {
		fmt.Fprintln(os.Stderr, ErrDrainTimeout)
		os.Exit(1) //nolint:gocritic // exitAfterDefer: exit immediately on drain timeout without closing resources still in use
	}
	return err
}
