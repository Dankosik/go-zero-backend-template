package resendworker

import (
	"cmp"
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/mail/resend"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry"
)

const startupAccessTimeout = 5 * time.Second

type Config struct {
	Postgres  postgres.Config   `yaml:"Postgres"`
	Mail      resend.Config     `yaml:"Mail"`
	Telemetry *telemetry.Config `yaml:"Telemetry"`
}

type Local struct {
	CheckAccess func(context.Context, *pgxpool.Pool) error
	PrepareTx   func(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error)
}

func (l Local) Main(owner, configFile string) {
	var run func(context.Context, *pgxpool.Pool, Config) error
	if l.validate() == nil {
		run = l.RunWithConfig
	}
	jobs.Command[Config]{
		Owner:        owner,
		ConfigFile:   configFile,
		ShutdownWait: mailworker.DefaultShutdown,
		Postgres:     func(c *Config) postgres.Config { return c.Postgres },
		Telemetry:    func(c *Config) *telemetry.Config { return c.Telemetry },
		Run:          run,
	}.Main()
}

func (l Local) RunWithConfig(ctx context.Context, pool *pgxpool.Pool, cfg Config) error {
	if err := l.validate(); err != nil {
		return err
	}
	transport, err := resend.New(cfg.Mail)
	if err != nil {
		return err
	}
	defer transport.CloseIdleConnections()
	return l.Run(ctx, pool, transport, cfg.Mail.WorkerLimit(), transport.Timeout())
}

func (l Local) Run(ctx context.Context, pool *pgxpool.Pool, transport mailworker.Transport, maxWorkers int, sendTimeout time.Duration) error {
	if err := l.validate(); err != nil {
		return err
	}
	if maxWorkers < 0 {
		return jobs.ErrRegistry
	}
	maxWorkers = cmp.Or(maxWorkers, 1)
	w := &mailworker.Worker{
		Pool:        pool,
		Transport:   transport,
		PrepareTx:   l.PrepareTx,
		SendTimeout: sendTimeout,
	}
	if err := w.ValidateWorker(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := l.checkStartupAccess(ctx, pool); err != nil {
		return err
	}
	r := jobs.NewRegistry()
	r.SetStopBudget(mailworker.DefaultSoftStop, mailworker.DefaultDrain)
	jobs.Register(r, mailenqueue.Queue, maxWorkers, w)
	return jobs.Run(ctx, pool, r)
}

func (l Local) validate() error {
	if l.CheckAccess == nil || l.PrepareTx == nil {
		return jobs.ErrRegistry
	}
	return nil
}

func (l Local) checkStartupAccess(ctx context.Context, pool *pgxpool.Pool) error {
	startup, cancel := context.WithTimeout(ctx, startupAccessTimeout)
	defer cancel()
	if err := l.CheckAccess(startup, pool); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	if err := mailworker.CheckAccess(startup, pool); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	return nil
}
