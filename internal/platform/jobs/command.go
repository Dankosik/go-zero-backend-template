package jobs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/telemetry"
)

type Config struct {
	Postgres  postgres.Config   `yaml:"Postgres"`
	Telemetry *telemetry.Config `yaml:"Telemetry"`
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
	slog.SetDefault(local.NewLogger(os.Stdout))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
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
	var err error
	if c.Postgres == nil || c.Telemetry == nil || c.Run == nil {
		err = ErrRegistry
	} else if file, flagErr := local.ParseConfigFlag(c.Owner+"-jobs", c.ConfigFile, args); flagErr != nil {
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
	if err := local.Load(file, &cfg); err != nil {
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
			closeCtx, done := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
			defer done()
			_ = postgres.ClosePool(closeCtx, pool)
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
