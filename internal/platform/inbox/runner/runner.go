// Package runner runs transactional inbox subscribers over the shared worker lifecycle.
package runner

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/postgres"
	local "example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/worker"
)

const (
	drainTimeout          = time.Second
	defaultStartupTimeout = worker.StartupTimeout
)

var (
	// ErrConfig reports invalid subscriber CLI flags, YAML, or specification fields.
	ErrConfig = inbox.ErrConfig
	// ErrAccess reports missing database privileges required by the subscriber.
	ErrAccess = inbox.ErrAccess

	errStartup = errors.New("subscriber_startup_failed")
)

// Config is the YAML configuration shape for a transactional inbox subscriber process.
type Config struct {
	Postgres        postgres.Config   `yaml:"Postgres"`
	JetStream       jetstream.Config  `yaml:"JetStream"`
	LogicalConsumer string            `yaml:"LogicalConsumer"`
	Durable         string            `yaml:"Durable"`
	Generation      string            `yaml:"Generation"`
	Telemetry       *telemetry.Config `yaml:"Telemetry"`
}

// Validate checks that logical consumer, durable name, and stream generation are non-empty and trimmed.
func (c Config) Validate() error {
	if !inbox.ValidSubscriptionName(c.LogicalConsumer) || !inbox.ValidSubscriptionName(c.Durable) ||
		!inbox.ValidSubscriptionName(c.Generation) {
		return ErrConfig
	}
	return nil
}

// Subscriber wires a JetStream durable pull consumer to a transactional inbox handler.
type Subscriber struct {
	Owner       string
	ServiceName string
	Stream      string
	Subject     string
	CheckAccess func(context.Context, *pgxpool.Pool) error
	Apply       func(logicalConsumer string) (inbox.Apply, error)
}

// Main runs the subscriber CLI process until signaled or failed.
func (s Subscriber) Main(defaultConfig string) {
	slog.SetDefault(local.NewLogger(os.Stdout))
	var args []string
	if len(os.Args) > 1 {
		args = os.Args[1:]
	}
	os.Exit(s.runMain(defaultConfig, args, os.Stderr))
}

// Run validates s and cfg, connects PostgreSQL and JetStream, and consumes until ctx ends.
func (s Subscriber) Run(ctx context.Context, cfg Config) error {
	return s.run(ctx, cfg, defaultStartupTimeout)
}

func (s Subscriber) run(ctx context.Context, cfg Config, startupTimeout time.Duration) error {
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
	var subRunner *inbox.Subscriber
	err = worker.Run(ctx, worker.Options{
		Owner:          s.Owner,
		ServiceName:    s.ServiceName,
		Postgres:       cfg.Postgres,
		Telemetry:      cfg.Telemetry,
		StartupTimeout: startupTimeout,
		CheckAccess: func(startup context.Context, pool *pgxpool.Pool) error {
			var subErr error
			subRunner, subErr = inbox.NewSubscriber(startup, pool)
			if subErr != nil {
				return subErr
			}
			return s.CheckAccess(startup, pool)
		},
	}, func(runCtx context.Context, _ *pgxpool.Pool) (runErr error) {
		startup, cancel := context.WithTimeout(runCtx, startupTimeout)
		defer cancel()
		client, err := jetstream.Open(startup, cfg.JetStream)
		if err != nil {
			return classifyStartupError(runCtx, startup, err)
		}
		defer func() {
			if !errors.Is(runErr, worker.ErrDrainTimeout) {
				drain, done := context.WithTimeout(context.WithoutCancel(runCtx), drainTimeout)
				defer done()
				if client.Drain(drain) != nil {
					runErr = errors.Join(runErr, jetstream.ErrDrain)
				}
			}
		}()
		consumer, err := client.Bind(startup, jetstream.ConsumerSpec{
			Stream:        s.Stream,
			Durable:       cfg.Durable,
			Subject:       s.Subject,
			HandlerBudget: inbox.HandlerBudget,
		})
		if err != nil {
			return classifyStartupError(runCtx, startup, err)
		}
		cancel()
		if err := runCtx.Err(); err != nil {
			return err
		}
		slog.InfoContext(runCtx, s.readyEvent())
		return subRunner.Run(runCtx, consumer, cfg.LogicalConsumer, cfg.Generation, apply)
	})
	if errors.Is(err, worker.ErrStartup) {
		return errStartup
	}
	return err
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
	case errors.Is(err, errStartup), errors.Is(err, worker.ErrStartup):
		return s.logPrefix() + "_failed"
	case errors.Is(err, jetstream.ErrDrain):
		return jetstream.ErrDrain.Error()
	default:
		return s.logPrefix() + "_failed"
	}
}

type execEnv struct {
	waitStopNotice func()
	defaultConfig  string
	args           []string
	run            func(context.Context, Config) error
	stderr         io.Writer
}

func (s Subscriber) runMain(defaultConfig string, args []string, stderr io.Writer) int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	noticeDone := make(chan struct{})
	stopNotice := context.AfterFunc(ctx, func() {
		defer close(noticeDone)
		slog.Info(s.stoppingEvent())
	})
	waitNotice := func() {
		if !stopNotice() {
			<-noticeDone
		}
	}
	defer waitNotice()
	return s.execute(ctx, execEnv{
		waitStopNotice: waitNotice,
		defaultConfig:  defaultConfig,
		args:           args,
		run:            s.Run,
		stderr:         stderr,
	})
}

func (s Subscriber) fail(stderr io.Writer, err error) int {
	return worker.ReportFailure(stderr, s.commandLabel(), err, s.reason)
}

func (s Subscriber) execute(ctx context.Context, env execEnv) int {
	if s.validate() != nil {
		return s.fail(env.stderr, ErrConfig)
	}
	if ctx.Err() != nil {
		return 0
	}
	file, err := local.ParseConfigFlag(s.ServiceName, env.defaultConfig, env.args)
	if err != nil {
		return s.fail(env.stderr, ErrConfig)
	}
	var cfg Config
	if local.Load(file, &cfg) != nil {
		return s.fail(env.stderr, ErrConfig)
	}
	err = env.run(ctx, cfg)
	if ctx.Err() != nil && env.waitStopNotice != nil {
		env.waitStopNotice()
	}
	if err != nil {
		return s.fail(env.stderr, err)
	}
	slog.InfoContext(ctx, s.drainedEvent())
	return 0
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

func (s Subscriber) readyEvent() string    { return s.logPrefix() + "_ready" }
func (s Subscriber) stoppingEvent() string { return s.logPrefix() + "_stopping" }
func (s Subscriber) drainedEvent() string  { return s.logPrefix() + "_drained" }
