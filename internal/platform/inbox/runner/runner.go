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
	shutdownWait             = 4 * time.Second
	drainTimeout             = time.Second
	telemetryShutdownTimeout = 500 * time.Millisecond
	defaultStartupTimeout    = 5 * time.Second
)

var (
	ErrConfig  = inbox.ErrConfig
	ErrAccess  = inbox.ErrAccess
	errStartup = errors.New("subscriber_startup_failed")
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
	if !inbox.ValidSubscriptionName(c.LogicalConsumer) || !inbox.ValidSubscriptionName(c.Durable) ||
		!inbox.ValidSubscriptionName(c.Generation) {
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
	var args []string
	if len(os.Args) > 1 {
		args = os.Args[1:]
	}
	os.Exit(s.runMain(defaultConfig, args, os.Stderr))
}

func (s Subscriber) Run(ctx context.Context, cfg Config) error {
	return s.run(ctx, cfg, defaultStartupTimeout)
}

func (s Subscriber) run(ctx context.Context, cfg Config, startupTimeout time.Duration) (err error) {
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
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if errors.Is(err, telemetry.ErrConfig) {
			return err
		}
		return errStartup
	}
	defer func() { //nolint:contextcheck // detached telemetry flush during shutdown
		_ = tel.Shutdown(telemetryShutdownTimeout)
	}()

	startup, cancel := context.WithTimeout(ctx, startupTimeout)
	defer cancel()

	pool, err := postgres.NewWorkerPool(startup, s.Owner, cfg.Postgres)
	if err != nil {
		return classifyStartupError(ctx, startup, err)
	}
	defer pool.Close()
	stopPoolMetrics := postgres.ObservePool(pool, "worker")
	defer stopPoolMetrics()

	subRunner, err := inbox.NewSubscriber(startup, pool)
	if err != nil {
		return classifyStartupError(ctx, startup, err)
	}
	if err := s.CheckAccess(startup, pool); err != nil {
		return classifyStartupError(ctx, startup, err)
	}

	client, err := jetstream.Open(startup, cfg.JetStream)
	if err != nil {
		return classifyStartupError(ctx, startup, err)
	}
	defer func() {
		drain, done := context.WithTimeout(context.WithoutCancel(ctx), drainTimeout)
		defer done()
		if client.Drain(drain) != nil {
			err = errors.Join(err, jetstream.ErrDrain)
		}
	}()

	consumer, err := client.Bind(startup, jetstream.ConsumerSpec{
		Stream:        s.Stream,
		Durable:       cfg.Durable,
		Subject:       s.Subject,
		HandlerBudget: inbox.HandlerBudget,
	})
	if err != nil {
		return classifyStartupError(ctx, startup, err)
	}
	cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	logx.Info(s.readyEvent())
	return subRunner.Run(ctx, consumer, cfg.LogicalConsumer, cfg.Generation, apply)
}

func classifyStartupError(ctx, startup context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if errors.Is(err, ErrConfig) || errors.Is(err, postgres.ErrConfig) ||
		errors.Is(err, jetstream.ErrConfig) || errors.Is(err, telemetry.ErrConfig) ||
		errors.Is(err, ErrAccess) || errors.Is(err, jetstream.ErrConsumer) ||
		errors.Is(err, jetstream.ErrUnavailable) {
		return err
	}
	if startup.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return errStartup
	}
	return err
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
	case errors.Is(err, errStartup):
		return s.logPrefix() + "_failed"
	case errors.Is(err, jetstream.ErrDrain):
		return jetstream.ErrDrain.Error()
	default:
		return s.logPrefix() + "_failed"
	}
}

type execEnv struct {
	done          <-chan struct{}
	wrapped       func()
	defaultConfig string
	args          []string
	run           func(context.Context, Config) error
	stderr        io.Writer
}

func (s Subscriber) runMain(defaultConfig string, args []string, stderr io.Writer) int {
	ctx, stop := local.WorkerContext(shutdownWait)
	defer stop()
	wrapped := proc.AddWrapUpListener(func() {
		logx.Info(s.stoppingEvent())
	})
	return s.execute(ctx, execEnv{
		done:          proc.Done(),
		wrapped:       wrapped,
		defaultConfig: defaultConfig,
		args:          args,
		run:           s.Run,
		stderr:        stderr,
	})
}

func (s Subscriber) fail(stderr io.Writer, err error) int {
	_, _ = fmt.Fprintln(stderr, s.commandLabel(), "failed", s.reason(err))
	return 1
}

func (s Subscriber) execute(ctx context.Context, env execEnv) int {
	stderr := env.stderr
	if stderr == nil {
		stderr = os.Stderr
	}
	if s.validate() != nil {
		return s.fail(stderr, ErrConfig)
	}
	select {
	case <-env.done:
		return 0
	default:
	}
	file, err := s.parseConfigFlag(env.defaultConfig, env.args)
	if err != nil {
		return s.fail(stderr, ErrConfig)
	}
	var cfg Config
	if local.LoadWithOptional(file, &cfg) != nil {
		return s.fail(stderr, ErrConfig)
	}
	err = env.run(ctx, cfg)
	if ctx.Err() != nil && env.wrapped != nil {
		env.wrapped()
	}
	if err != nil {
		return s.fail(stderr, err)
	}
	logx.Info(s.drainedEvent())
	return 0
}

func (s Subscriber) parseConfigFlag(defaultConfig string, args []string) (string, error) {
	flags := flag.NewFlagSet(s.ServiceName, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	file := defaultConfig
	var sawFile bool
	flags.Func("f", "subscriber configuration", func(value string) error {
		if sawFile || strings.TrimSpace(value) == "" {
			return ErrConfig
		}
		sawFile = true
		file = value
		return nil
	})
	if flags.Parse(args) != nil || flags.NArg() != 0 || strings.TrimSpace(file) == "" {
		return "", ErrConfig
	}
	return file, nil
}

func (s Subscriber) validate() error {
	if s.Owner == "" || strings.TrimSpace(s.Owner) != s.Owner ||
		!telemetry.ValidServiceName(s.ServiceName) ||
		s.Stream == "" || strings.TrimSpace(s.Stream) != s.Stream ||
		s.Subject == "" || strings.TrimSpace(s.Subject) != s.Subject ||
		s.CheckAccess == nil || s.Apply == nil {
		return ErrConfig
	}
	return nil
}

func (s Subscriber) logPrefix() string {
	if !telemetry.ValidServiceName(s.ServiceName) {
		return "subscriber"
	}
	return strings.ReplaceAll(s.ServiceName, "-", "_")
}

func (s Subscriber) commandLabel() string {
	if !telemetry.ValidServiceName(s.ServiceName) {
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
