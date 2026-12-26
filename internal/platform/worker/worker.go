// Package worker provides the shared startup, telemetry, PostgreSQL worker-pool,
// and bounded-shutdown lifecycle for background job, relay, and subscriber processes.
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
	// StartupTimeout bounds initial PostgreSQL pool setup and startup checks.
	StartupTimeout           = 5 * time.Second
	poolCloseTimeout         = time.Second
	telemetryShutdownTimeout = 500 * time.Millisecond
)

var (
	// ErrConfig reports invalid CLI flags or YAML configuration.
	ErrConfig = errors.New("worker_config_invalid")
	// ErrStartup reports an unexpected dependency or startup failure.
	ErrStartup = errors.New("worker_startup_failed")
	// ErrDrainTimeout reports that in-flight work exceeded the shutdown drain budget.
	// When Run returns an error matching ErrDrainTimeout, blocking cleanup steps are
	// skipped so the process exits within its shutdown budget.
	ErrDrainTimeout = errors.New("job_drain_timeout")
)

// Options configures a background worker process managed by Run.
type Options struct {
	Owner          string
	ServiceName    string
	Postgres       postgres.Config
	Telemetry      *telemetry.Config
	StartupTimeout time.Duration
	CheckAccess    func(context.Context, *pgxpool.Pool) error
}

// Run starts telemetry, opens and observes a PostgreSQL worker pool, optionally
// runs CheckAccess within StartupTimeout, and invokes run(ctx, pool).
//
// The run callback must stop all work using the pool within its drain budget
// and release any outbound clients it owns before returning.
// If the drain budget expires with work still active, run must return an error
// matching [ErrDrainTimeout].
//
// Once the callback is entered, Run flushes telemetry, unregisters pool metrics,
// and closes the pool within bounded deadlines. Startup failures unwind these
// dependencies in reverse acquisition order. An error matching ErrDrainTimeout
// skips cleanup.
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
	// Keep pool observations available for the final export after the callback.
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

// Main runs a standard CLI worker process with structured stdout logging,
// SIGINT/SIGTERM cancellation, and the exit code returned by exec.
// The exec callback is responsible for writing only safe diagnostics to stderr.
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

// ReportFailure writes one failure line to stderr and returns 1 for a non-nil
// error. It returns 0 without writing for a nil error. Supply a safe label and,
// for a non-nil error, a reason function that returns safe text. Both strings
// are written verbatim.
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
