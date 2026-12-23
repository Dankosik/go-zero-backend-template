package runner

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
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/proc"

	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/telemetry"
)

const (
	startupTimeout           = 5 * time.Second
	shutdownWait             = 4 * time.Second
	drainTimeout             = time.Second
	telemetryShutdownTimeout = 500 * time.Millisecond
)

var (
	ErrConfig = inbox.ErrConfig
	ErrAccess = inbox.ErrAccess
)

type Config struct {
	Postgres        postgres.Config
	JetStream       jetstream.Config
	LogicalConsumer string
	Durable         string
	Generation      string
	Telemetry       *telemetry.Config
}

func (c Config) Validate() error {
	if c.LogicalConsumer == "" || strings.TrimSpace(c.LogicalConsumer) != c.LogicalConsumer ||
		c.Durable == "" || strings.TrimSpace(c.Durable) != c.Durable ||
		c.Generation == "" || strings.TrimSpace(c.Generation) != c.Generation {
		return ErrConfig
	}
	return nil
}

type Subscriber struct {
	Owner       string
	ServiceName string
	Stream      string
	Subject     string
	CheckAccess func(context.Context, *pgxpool.Pool) error
	Apply       func(logicalConsumer string) (inbox.Apply, error)
}

func (s Subscriber) Main(defaultConfig string) {
	file := flag.String("f", defaultConfig, "subscriber configuration")
	flag.Parse()
	os.Exit(s.runMain(*file, flag.NArg(), os.Stderr))
}

func (s Subscriber) Run(ctx context.Context, cfg Config) (err error) {
	if err := s.validate(); err != nil {
		return err
	}
	if err := cfg.Validate(); err != nil {
		return err
	}
	apply, err := s.Apply(cfg.LogicalConsumer)
	if err != nil {
		return err
	}
	if apply == nil {
		return ErrConfig
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var telCfg telemetry.Config
	if cfg.Telemetry != nil {
		telCfg = *cfg.Telemetry
	}
	tel, err := telemetry.Start(ctx, s.ServiceName, telCfg)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	defer func() { _ = tel.Shutdown(telemetryShutdownTimeout) }() //nolint:contextcheck // detached telemetry flush during shutdown

	startup, cancel := context.WithTimeout(ctx, startupTimeout)
	defer cancel()

	pool, err := postgres.NewWorkerPool(startup, s.Owner, cfg.Postgres)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	defer pool.Close()
	stopPoolMetrics := postgres.ObservePool(pool, "worker")
	defer stopPoolMetrics()

	subRunner, err := inbox.NewSubscriber(startup, pool)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	if err := s.CheckAccess(startup, pool); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}

	client, err := jetstream.Open(startup, cfg.JetStream)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	defer func() {
		drain, done := context.WithTimeout(context.WithoutCancel(ctx), drainTimeout)
		defer done()
		if client.Drain(drain) != nil {
			err = errors.Join(err, jetstream.ErrDrain)
		}
	}()

	consumer, err := client.Bind(startup, s.Stream, cfg.Durable, s.Subject, inbox.HandlerBudget)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	logx.Info(s.readyEvent())
	return subRunner.Run(ctx, consumer, cfg.LogicalConsumer, cfg.Generation, apply)
}

func (s Subscriber) reason(err error) string {
	switch {
	case errors.Is(err, ErrConfig), errors.Is(err, postgres.ErrConfig),
		errors.Is(err, jetstream.ErrConfig), errors.Is(err, telemetry.ErrConfig):
		return ErrConfig.Error()
	case errors.Is(err, ErrAccess):
		return ErrAccess.Error()
	case errors.Is(err, jetstream.ErrConsumer):
		return jetstream.ErrConsumer.Error()
	case errors.Is(err, jetstream.ErrUnavailable):
		return jetstream.ErrUnavailable.Error()
	case errors.Is(err, context.Canceled):
		return "startup_canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "startup_timeout"
	case errors.Is(err, jetstream.ErrDrain):
		return jetstream.ErrDrain.Error()
	default:
		return s.logPrefix() + "_failed"
	}
}

func (s Subscriber) runMain(file string, extraArgs int, stderr io.Writer) int {
	ctx, stop := local.WorkerContext(shutdownWait)
	wrapped := proc.AddWrapUpListener(func() {
		logx.Info(s.stoppingEvent())
	})
	return s.execute(ctx, stop, proc.Done(), wrapped, file, extraArgs, s.Run, stderr)
}

func (s Subscriber) execute(
	ctx context.Context,
	stop context.CancelFunc,
	done <-chan struct{},
	wrapped func(),
	file string,
	extraArgs int,
	runFn func(context.Context, Config) error,
	stderr io.Writer,
) int {
	if stop != nil {
		defer stop()
	}
	if stderr == nil {
		stderr = os.Stderr
	}
	if s.validate() != nil {
		_, _ = fmt.Fprintln(stderr, s.commandLabel(), "failed", ErrConfig)
		return 1
	}
	select {
	case <-done:
		return 0
	default:
	}
	if extraArgs != 0 {
		_, _ = fmt.Fprintln(stderr, s.commandLabel(), "failed", ErrConfig)
		return 1
	}
	var cfg Config
	if local.LoadWithOptional(file, &cfg) != nil {
		_, _ = fmt.Fprintln(stderr, s.commandLabel(), "failed", ErrConfig)
		return 1
	}
	err := runFn(ctx, cfg)
	if ctx.Err() != nil && wrapped != nil {
		wrapped()
	}
	if err != nil {
		_, _ = fmt.Fprintln(stderr, s.commandLabel(), "failed", s.reason(err))
		return 1
	}
	logx.Info(s.drainedEvent())
	return 0
}

func (s Subscriber) validate() error {
	if s.Owner == "" || strings.TrimSpace(s.Owner) != s.Owner ||
		!validServiceName(s.ServiceName) ||
		s.Stream == "" || strings.TrimSpace(s.Stream) != s.Stream ||
		s.Subject == "" || strings.TrimSpace(s.Subject) != s.Subject ||
		s.CheckAccess == nil || s.Apply == nil {
		return ErrConfig
	}
	return nil
}

func (s Subscriber) logPrefix() string {
	if !validServiceName(s.ServiceName) {
		return "subscriber"
	}
	return strings.ReplaceAll(s.ServiceName, "-", "_")
}

func (s Subscriber) commandLabel() string {
	if !validServiceName(s.ServiceName) {
		return "subscriber"
	}
	return strings.ReplaceAll(s.ServiceName, "-", " ")
}

func (s Subscriber) readyEvent() string {
	return s.logPrefix() + "_ready"
}

func (s Subscriber) stoppingEvent() string {
	return s.logPrefix() + "_stopping"
}

func (s Subscriber) drainedEvent() string {
	return s.logPrefix() + "_drained"
}

func validServiceName(name string) bool {
	if name == "" || len(name) > 64 {
		return false
	}
	for i := range len(name) {
		c := name[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' && c != '_' {
			return false
		}
	}
	return true
}
