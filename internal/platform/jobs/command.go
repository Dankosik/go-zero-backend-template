package jobs

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/telemetry"
)

type Config struct {
	Postgres  postgres.Config
	Telemetry *telemetry.Config
}

func NoTelemetry[C any](*C) *telemetry.Config { return nil }

func Main(owner, configFile string, run func(context.Context, *pgxpool.Pool) error) {
	var runCfg func(context.Context, *pgxpool.Pool, Config) error
	if run != nil {
		runCfg = func(ctx context.Context, pool *pgxpool.Pool, _ Config) error { return run(ctx, pool) }
	}
	MainWith(owner, configFile, 4*time.Second,
		func(c *Config) postgres.Config { return c.Postgres },
		func(c *Config) *telemetry.Config { return c.Telemetry },
		runCfg,
	)
}

func MainWith[C any](owner, configFile string, shutdownWait time.Duration,
	pg func(*C) postgres.Config,
	tel func(*C) *telemetry.Config,
	run func(context.Context, *pgxpool.Pool, C) error,
) {
	if shutdownWait <= 0 {
		shutdownWait = 4 * time.Second
	}
	ctx, stop := local.WorkerContext(shutdownWait)
	var args []string
	if len(os.Args) > 1 {
		args = os.Args[1:]
	}
	code := execute(ctx, args, os.Stderr, owner, configFile, pg, tel, run)
	stop()
	if code != 0 {
		os.Exit(code)
	}
}

func execute[C any](ctx context.Context, args []string, stderr io.Writer, owner, configFile string,
	pg func(*C) postgres.Config,
	tel func(*C) *telemetry.Config,
	run func(context.Context, *pgxpool.Pool, C) error,
) int {
	if stderr == nil {
		stderr = os.Stderr
	}
	flags := flag.NewFlagSet(owner+"-jobs", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	file := configFile
	var sawFile bool
	flags.Func("f", "worker configuration", func(value string) error {
		if sawFile || strings.TrimSpace(value) == "" {
			return ErrConfig
		}
		sawFile = true
		file = value
		return nil
	})
	var err error
	if flags.Parse(args) != nil || flags.NArg() != 0 {
		err = ErrConfig
	} else {
		err = serveWith(ctx, owner, file, pg, tel, run)
	}
	if err != nil {
		reason := StartupReason(err)
		if errors.Is(err, ErrConfig) || errors.Is(err, postgres.ErrConfig) || errors.Is(err, telemetry.ErrConfig) {
			reason = ErrConfig.Error()
		}
		_, _ = fmt.Fprintln(stderr, owner, "jobs failed", reason)
		return 1
	}
	return 0
}

func serveWith[C any](ctx context.Context, owner, file string,
	pg func(*C) postgres.Config,
	tel func(*C) *telemetry.Config,
	run func(context.Context, *pgxpool.Pool, C) error,
) error {
	if pg == nil || tel == nil || run == nil {
		return ErrRegistry
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var c C
	if err := local.LoadWithOptional(file, &c); err != nil {
		return ErrConfig
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var telCfg telemetry.Config
	if cfg := tel(&c); cfg != nil {
		telCfg = *cfg
	}
	rt, err := telemetry.Start(ctx, owner+"-jobs", telCfg)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return err
	}
	defer func() { _ = rt.Shutdown(500 * time.Millisecond) }() //nolint:contextcheck // detached telemetry flush during shutdown
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	pool, err := postgres.NewWorkerPool(startup, owner, pg(&c))
	cancel()
	if err != nil {
		return err
	}
	defer pool.Close()
	stopPoolMetrics := postgres.ObservePool(pool, "worker")
	defer stopPoolMetrics()
	err = run(ctx, pool, c)
	if errors.Is(err, ErrDrainTimeout) {
		fmt.Fprintln(os.Stderr, ErrDrainTimeout)
		os.Exit(1) //nolint:gocritic // exitAfterDefer: exit immediately on drain timeout without closing resources still in use
	}
	return err
}
