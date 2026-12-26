package worker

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
	local "example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/telemetry"
)

const (
	StartupTimeout           = 5 * time.Second
	poolCloseTimeout         = time.Second
	telemetryShutdownTimeout = 500 * time.Millisecond
)

var (
	ErrConfig       = errors.New("worker_config_invalid")
	ErrStartup      = errors.New("worker_startup_failed")
	ErrDrainTimeout = errors.New("job_drain_timeout")
)

type Options struct {
	Owner          string
	ServiceName    string
	Postgres       postgres.Config
	Telemetry      *telemetry.Config
	StartupTimeout time.Duration
	CheckAccess    func(context.Context, *pgxpool.Pool) error
}

func Run(ctx context.Context, opts Options, run func(context.Context, *pgxpool.Pool) error) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	if run == nil {
		return ErrConfig
	}
	ifDrained := func(fn func()) {
		if !errors.Is(err, ErrDrainTimeout) {
			fn()
		}
	}

	var telCfg telemetry.Config
	if opts.Telemetry != nil {
		telCfg = *opts.Telemetry
	}
	rt, err := telemetry.Start(ctx, opts.ServiceName, telCfg)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if errors.Is(err, telemetry.ErrConfig) {
			return fmt.Errorf("%w: %w", ErrConfig, err)
		}
		return err
	}
	shutdownTelemetry := func() { //nolint:contextcheck // detached telemetry flush during shutdown
		_ = rt.Shutdown(telemetryShutdownTimeout)
	}
	var handedOff bool
	defer ifDrained(func() {
		if !handedOff {
			shutdownTelemetry()
		}
	})

	timeout := opts.StartupTimeout
	if timeout <= 0 {
		timeout = StartupTimeout
	}
	startup, cancelStartup := context.WithTimeout(ctx, timeout)
	defer cancelStartup()
	pool, err := postgres.NewWorkerPool(startup, opts.Owner, opts.Postgres)
	if err != nil {
		if errors.Is(err, postgres.ErrConfig) {
			return fmt.Errorf("%w: %w", ErrConfig, err)
		}
		return classifyStartupError(ctx, startup, err)
	}
	defer ifDrained(func() {
		closeCtx, done := context.WithTimeout(context.WithoutCancel(ctx), poolCloseTimeout)
		defer done()
		_ = postgres.ClosePool(closeCtx, pool)
	})
	stopPoolMetrics := postgres.ObservePool(pool, "worker")
	defer ifDrained(stopPoolMetrics)

	if opts.CheckAccess != nil {
		if err := opts.CheckAccess(startup, pool); err != nil {
			return classifyStartupError(ctx, startup, err)
		}
	}
	cancelStartup()
	if err := ctx.Err(); err != nil {
		return err
	}
	defer ifDrained(shutdownTelemetry)
	handedOff = true
	local.LogRuntime(ctx, "worker")
	return run(ctx, pool)
}

func classifyStartupError(parent, startup context.Context, err error) error {
	if parentErr := parent.Err(); parentErr != nil {
		return parentErr
	}
	if startup.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return ErrStartup
	}
	return err
}

func Main(exec func(ctx context.Context, args []string, stderr io.Writer) int) {
	slog.SetDefault(local.NewLogger(os.Stdout))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	var args []string
	if len(os.Args) > 1 {
		args = os.Args[1:]
	}
	code := exec(ctx, args, os.Stderr)
	stop()
	if code != 0 {
		os.Exit(code)
	}
}

func ReportFailure(stderr io.Writer, label string, err error, reason func(error) string) int {
	if err == nil {
		return 0
	}
	if stderr == nil {
		stderr = os.Stderr
	}
	_, _ = fmt.Fprintln(stderr, label, "failed", reason(err))
	return 1
}
