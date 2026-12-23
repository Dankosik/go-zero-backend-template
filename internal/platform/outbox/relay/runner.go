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
	"unicode"
	"unicode/utf8"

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
	code := r.execute(ctx, args, os.Stderr, defaultConfig, r.Run)
	stop()
	if code != 0 {
		os.Exit(code)
	}
}

func (r Runner) Run(ctx context.Context, cfg Config) (err error) {
	checkAccess, authorize, err := r.resolveProcess()
	if err != nil {
		return err
	}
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

	return r.runWithPool(ctx, pool, cfg.JetStream, checkAccess, authorize)
}

func (r Runner) RunWithPublisher(
	ctx context.Context,
	pool *pgxpool.Pool,
	publish func(context.Context, string, *nats.Msg) (*jetstream.PubAck, error),
) error {
	checkAccess, authorize, err := r.resolveWorker()
	if err != nil {
		return err
	}
	if pool == nil || publish == nil {
		return jobs.ErrRegistry
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := checkStartupAccess(ctx, pool, checkAccess); err != nil {
		return err
	}
	return normalizeRunError(r.runPrepared(ctx, pool, publish, authorize))
}

func (r Runner) runWithPool(
	ctx context.Context,
	pool *pgxpool.Pool,
	jsCfg broker.Config,
	checkAccess func(context.Context, *pgxpool.Pool) error,
	authorize func(context.Context, *pgxpool.Pool, int64, outbox.PublishEventV1) error,
) (err error) {
	if err := checkStartupAccess(ctx, pool, checkAccess); err != nil {
		return err
	}
	client, err := broker.Open(ctx, jsCfg)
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
	return normalizeRunError(r.runPrepared(ctx, pool, client.Publish, authorize))
}

func (r Runner) runPrepared(
	ctx context.Context,
	pool *pgxpool.Pool,
	publish func(context.Context, string, *nats.Msg) (*jetstream.PubAck, error),
	authorize func(context.Context, *pgxpool.Pool, int64, outbox.PublishEventV1) error,
) error {
	registry := r.Register(&Worker{
		Authorize: func(workCtx context.Context, jobID int64, pub outbox.PublishEventV1) error {
			return authorize(workCtx, pool, jobID, pub)
		},
		Publish: publish,
	})
	return jobs.Run(ctx, pool, registry)
}

func (r Runner) execute(
	ctx context.Context,
	args []string,
	stderr io.Writer,
	defaultConfig string,
	runFn func(context.Context, Config) error,
) int {
	if stderr == nil {
		stderr = os.Stderr
	}
	if _, _, err := r.resolveProcess(); err != nil || runFn == nil {
		_, _ = fmt.Fprintln(stderr, r.commandLabel(), "failed", jobs.ErrRegistry.Error())
		return 1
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
	var err error
	if flags.Parse(args) != nil || flags.NArg() != 0 || strings.TrimSpace(file) == "" {
		err = jobs.ErrConfig
	} else if ctxErr := ctx.Err(); ctxErr != nil {
		err = ctxErr
	} else {
		var cfg Config
		if local.LoadWithOptional(file, &cfg) != nil {
			err = jobs.ErrConfig
		} else {
			err = runFn(ctx, cfg)
		}
	}
	if err != nil {
		_, _ = fmt.Fprintln(stderr, r.commandLabel(), "failed", reason(err))
		return 1
	}
	return 0
}

func (r Runner) resolveProcess() (
	func(context.Context, *pgxpool.Pool) error,
	func(context.Context, *pgxpool.Pool, int64, outbox.PublishEventV1) error,
	error,
) {
	if r.Owner == "" || strings.TrimSpace(r.Owner) != r.Owner || !telemetry.ValidServiceName(r.ServiceName) {
		return nil, nil, jobs.ErrRegistry
	}
	return r.resolveWorker()
}

func (r Runner) resolveWorker() (
	func(context.Context, *pgxpool.Pool) error,
	func(context.Context, *pgxpool.Pool, int64, outbox.PublishEventV1) error,
	error,
) {
	if r.Register == nil {
		return nil, nil, jobs.ErrRegistry
	}
	hasRoutes := r.Routes != nil
	hasCustom := r.CheckAccess != nil || r.Authorize != nil
	if hasRoutes == hasCustom {
		return nil, nil, jobs.ErrRegistry
	}
	if hasRoutes {
		routes := maps.Clone(r.Routes)
		if len(routes) == 0 {
			return nil, nil, jobs.ErrRegistry
		}
		for binding, destination := range routes {
			if !binding.Valid() || !validDestination(destination) {
				return nil, nil, jobs.ErrRegistry
			}
		}
		return routes.CheckAccess, routes.Authorize, nil
	}
	if r.CheckAccess == nil || r.Authorize == nil {
		return nil, nil, jobs.ErrRegistry
	}
	return r.CheckAccess, r.Authorize, nil
}

func (r Runner) commandLabel() string {
	if !telemetry.ValidServiceName(r.ServiceName) {
		return "relay"
	}
	return strings.ReplaceAll(r.ServiceName, "-", " ")
}

func checkStartupAccess(
	ctx context.Context,
	pool *pgxpool.Pool,
	checkAccess func(context.Context, *pgxpool.Pool) error,
) error {
	startup, cancel := context.WithTimeout(ctx, startupTimeout)
	defer cancel()
	if err := checkAccess(startup, pool); err != nil {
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

func validDestination(name string) bool {
	return name != "" && utf8.ValidString(name) && !strings.ContainsAny(name, ".*>/\\") &&
		strings.IndexFunc(name, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) < 0
}
