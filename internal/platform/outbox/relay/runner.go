package relay

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	broker "example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/telemetry"
)

const (
	startupTimeout           = 5 * time.Second
	shutdownWait             = 5 * time.Second
	drainTimeout             = time.Second
	telemetryShutdownTimeout = 500 * time.Millisecond
)

var errStartup = errors.New("job_startup_failed")

type Config struct {
	Postgres  postgres.Config
	JetStream broker.Config
	Telemetry *telemetry.Config
}

type Runner struct {
	Owner       string
	ServiceName string
	Routes      outbox.Routes
	CheckAccess func(context.Context, *pgxpool.Pool) error
	Authorize   func(context.Context, *pgxpool.Pool, int64, outbox.PublishEventV1) error
	Register    func(*Worker) *jobs.Registry
}

func SingleQueue(maxWorkers int) func(*Worker) *jobs.Registry {
	if maxWorkers <= 0 {
		return nil
	}
	return func(worker *Worker) *jobs.Registry {
		r := jobs.NewRegistry()
		jobs.Register(r, outbox.Queue, maxWorkers, worker)
		return r
	}
}

func (r Runner) Main(defaultConfig string) {
	ctx, stop := local.WorkerContext(shutdownWait)
	var args []string
	if len(os.Args) > 1 {
		args = os.Args[1:]
	}
	code := r.execute(ctx, args, os.Stderr, defaultConfig)
	stop()
	if code != 0 {
		os.Exit(code)
	}
}

func (r Runner) Run(ctx context.Context, cfg Config) error {
	process, err := r.resolveProcess()
	if err != nil {
		return err
	}
	return process.runProcess(ctx, cfg)
}

func (r Runner) runProcess(ctx context.Context, cfg Config) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	var telCfg telemetry.Config
	if cfg.Telemetry != nil {
		telCfg = *cfg.Telemetry
	}
	rt, err := telemetry.Start(ctx, r.ServiceName, telCfg)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return err
	}
	defer func() { //nolint:contextcheck // detached telemetry flush during shutdown
		if !errors.Is(err, jobs.ErrDrainTimeout) {
			_ = rt.Shutdown(telemetryShutdownTimeout)
		}
	}()

	pgStartup, cancelPG := context.WithTimeout(ctx, startupTimeout)
	pool, err := postgres.NewWorkerPool(pgStartup, r.Owner, cfg.Postgres)
	pgTimedOut := pgStartup.Err() != nil
	cancelPG()
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if pgTimedOut || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return errStartup
		}
		return err
	}
	defer func() {
		if !errors.Is(err, jobs.ErrDrainTimeout) {
			pool.Close()
		}
	}()
	stopPoolMetrics := postgres.ObservePool(pool, "worker")
	defer func() {
		if !errors.Is(err, jobs.ErrDrainTimeout) {
			stopPoolMetrics()
		}
	}()

	if err := r.checkStartupAccess(ctx, pool); err != nil {
		return err
	}
	client, err := broker.Open(ctx, cfg.JetStream)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return err
	}
	defer func() {
		if errors.Is(err, jobs.ErrDrainTimeout) {
			return
		}
		drain, stop := context.WithTimeout(context.WithoutCancel(ctx), drainTimeout)
		defer stop()
		if client.Drain(drain) != nil {
			err = errors.Join(err, broker.ErrDrain)
		}
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	return r.runJobs(ctx, pool, client.Publish)
}

func (r Runner) RunWithPublisher(
	ctx context.Context,
	pool *pgxpool.Pool,
	publish func(context.Context, string, *nats.Msg) (*jetstream.PubAck, error),
) error {
	worker, err := r.resolveWorker()
	if err != nil {
		return err
	}
	if pool == nil || publish == nil {
		return jobs.ErrRegistry
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := worker.checkStartupAccess(ctx, pool); err != nil {
		return err
	}
	return worker.runJobs(ctx, pool, publish)
}

func (r Runner) runJobs(
	ctx context.Context,
	pool *pgxpool.Pool,
	publish func(context.Context, string, *nats.Msg) (*jetstream.PubAck, error),
) error {
	registry := r.Register(&Worker{
		Authorize: func(workCtx context.Context, jobID int64, pub outbox.PublishEventV1) error {
			return r.Authorize(workCtx, pool, jobID, pub)
		},
		Publish: publish,
	})
	return normalizeRunError(jobs.Run(ctx, pool, registry))
}

func (r Runner) execute(
	ctx context.Context,
	args []string,
	stderr io.Writer,
	defaultConfig string,
) int {
	process, err := r.resolveProcess()
	if err != nil {
		return r.report(stderr, err)
	}
	flags := flag.NewFlagSet(r.ServiceName, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	file := defaultConfig
	var sawFile bool
	flags.Func("f", "relay configuration", func(value string) error {
		if sawFile || strings.TrimSpace(value) == "" {
			return jobs.ErrConfig
		}
		sawFile = true
		file = value
		return nil
	})
	if flags.Parse(args) != nil || flags.NArg() != 0 || strings.TrimSpace(file) == "" {
		return r.report(stderr, jobs.ErrConfig)
	}
	if err := ctx.Err(); err != nil {
		return r.report(stderr, err)
	}
	var cfg Config
	if local.LoadWithOptional(file, &cfg) != nil {
		return r.report(stderr, jobs.ErrConfig)
	}
	return r.report(stderr, process.runProcess(ctx, cfg))
}

func (r Runner) report(stderr io.Writer, err error) int {
	if err != nil {
		_, _ = fmt.Fprintln(stderr, r.commandLabel(), "failed", reason(err))
		return 1
	}
	return 0
}

func (r Runner) resolveProcess() (Runner, error) {
	if r.Owner == "" || strings.TrimSpace(r.Owner) != r.Owner || !telemetry.ValidServiceName(r.ServiceName) {
		return Runner{}, jobs.ErrRegistry
	}
	return r.resolveWorker()
}

func (r Runner) resolveWorker() (Runner, error) {
	if r.Register == nil {
		return Runner{}, jobs.ErrRegistry
	}
	if r.Routes != nil {
		routes := maps.Clone(r.Routes)
		if !routes.Valid() || r.CheckAccess != nil || r.Authorize != nil {
			return Runner{}, jobs.ErrRegistry
		}
		r.Routes = nil
		r.CheckAccess, r.Authorize = routes.CheckAccess, routes.Authorize
	}
	if r.CheckAccess == nil || r.Authorize == nil {
		return Runner{}, jobs.ErrRegistry
	}
	return r, nil
}

func (r Runner) commandLabel() string {
	if !telemetry.ValidServiceName(r.ServiceName) {
		return "relay"
	}
	return strings.ReplaceAll(r.ServiceName, "-", " ")
}

func (r Runner) checkStartupAccess(ctx context.Context, pool *pgxpool.Pool) error {
	startup, cancel := context.WithTimeout(ctx, startupTimeout)
	defer cancel()
	if err := r.CheckAccess(startup, pool); err != nil {
		return classifyAccessError(ctx, startup, err)
	}
	if err := jobs.CheckWorkerAccess(startup, pool); err != nil {
		return classifyAccessError(ctx, startup, err)
	}
	return ctx.Err()
}

func classifyAccessError(parent, startup context.Context, err error) error {
	if parentErr := parent.Err(); parentErr != nil {
		return parentErr
	}
	if errors.Is(err, jobs.ErrAccess) {
		return err
	}
	if pg, ok := errors.AsType[*pgconn.PgError](err); ok && pg.Code == pgerrcode.InsufficientPrivilege {
		return fmt.Errorf("%w: %w", jobs.ErrAccess, err)
	}
	if errors.Is(err, outbox.ErrInvalid) {
		return jobs.ErrRegistry
	}
	if startup.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return errStartup
	}
	return fmt.Errorf("%w: %w", errStartup, err)
}

func normalizeRunError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, jobs.ErrRegistry) || errors.Is(err, jobs.ErrUnknownKind) ||
		errors.Is(err, jobs.ErrDrainTimeout) || errors.Is(err, jobs.ErrAccess) ||
		errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return fmt.Errorf("%w: %w", errStartup, err)
}

func reason(err error) string {
	switch {
	case errors.Is(err, jobs.ErrDrainTimeout):
		return jobs.ErrDrainTimeout.Error()
	case errors.Is(err, jobs.ErrRegistry):
		return jobs.ErrRegistry.Error()
	case errors.Is(err, jobs.ErrConfig), errors.Is(err, postgres.ErrConfig),
		errors.Is(err, broker.ErrConfig), errors.Is(err, telemetry.ErrConfig):
		return jobs.ErrConfig.Error()
	case errors.Is(err, jobs.ErrAccess):
		return jobs.ErrAccess.Error()
	case errors.Is(err, jobs.ErrUnknownKind):
		return jobs.StartupReason(jobs.ErrUnknownKind)
	case errors.Is(err, broker.ErrUnavailable):
		return broker.ErrUnavailable.Error()
	case errors.Is(err, context.Canceled):
		return "startup_canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "startup_timeout"
	case errors.Is(err, errStartup):
		return errStartup.Error()
	case errors.Is(err, broker.ErrDrain):
		return broker.ErrDrain.Error()
	default:
		return jobs.StartupReason(err)
	}
}
