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

type Command[C any] struct {
	Owner        string
	ConfigFile   string
	ShutdownWait time.Duration
	Postgres     func(*C) postgres.Config
	Telemetry    func(*C) *telemetry.Config
	Run          func(context.Context, *pgxpool.Pool, C) error
}

func Main(owner, configFile string, run func(context.Context, *pgxpool.Pool) error) {
	var runCfg func(context.Context, *pgxpool.Pool, Config) error
	if run != nil {
		runCfg = func(ctx context.Context, pool *pgxpool.Pool, _ Config) error { return run(ctx, pool) }
	}
	Command[Config]{
		Owner:        owner,
		ConfigFile:   configFile,
		ShutdownWait: 4 * time.Second,
		Postgres:     func(c *Config) postgres.Config { return c.Postgres },
		Telemetry:    func(c *Config) *telemetry.Config { return c.Telemetry },
		Run:          runCfg,
	}.Main()
}

func (c Command[C]) Main() {
	shutdownWait := c.ShutdownWait
	if shutdownWait <= 0 {
		shutdownWait = 4 * time.Second
	}
	ctx, stop := local.WorkerContext(shutdownWait)
	var args []string
	if len(os.Args) > 1 {
		args = os.Args[1:]
	}
	code := c.execute(ctx, args, os.Stderr)
	stop()
	if code != 0 {
		os.Exit(code)
	}
}

func (c Command[C]) execute(ctx context.Context, args []string, stderr io.Writer) int {
	if stderr == nil {
		stderr = os.Stderr
	}
	flags := flag.NewFlagSet(c.Owner+"-jobs", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	file := c.ConfigFile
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
		err = c.serve(ctx, file)
	}
	if err != nil {
		reason := StartupReason(err)
		if errors.Is(err, ErrConfig) || errors.Is(err, postgres.ErrConfig) || errors.Is(err, telemetry.ErrConfig) {
			reason = ErrConfig.Error()
		}
		_, _ = fmt.Fprintln(stderr, c.Owner, "jobs failed", reason)
		return 1
	}
	return 0
}

func (c Command[C]) serve(ctx context.Context, file string) (err error) {
	if c.Postgres == nil || c.Telemetry == nil || c.Run == nil {
		return ErrRegistry
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var cfg C
	if err := local.LoadWithOptional(file, &cfg); err != nil {
		return ErrConfig
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var telCfg telemetry.Config
	if sel := c.Telemetry(&cfg); sel != nil {
		telCfg = *sel
	}
	rt, err := telemetry.Start(ctx, c.Owner+"-jobs", telCfg)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return err
	}
	defer func() { //nolint:contextcheck // detached telemetry flush during shutdown
		if !errors.Is(err, ErrDrainTimeout) {
			_ = rt.Shutdown(500 * time.Millisecond)
		}
	}()
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	pool, err := postgres.NewWorkerPool(startup, c.Owner, c.Postgres(&cfg))
	cancel()
	if err != nil {
		return err
	}
	defer func() {
		if !errors.Is(err, ErrDrainTimeout) {
			pool.Close()
		}
	}()
	stopPoolMetrics := postgres.ObservePool(pool, "worker")
	defer func() {
		if !errors.Is(err, ErrDrainTimeout) {
			stopPoolMetrics()
		}
	}()
	return c.Run(ctx, pool, cfg)
}
