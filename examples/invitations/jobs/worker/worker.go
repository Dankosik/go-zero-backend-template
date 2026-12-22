package worker

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/jobs/prepare"
	"example.com/backend/internal/platform/jobs"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/mail/resend"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry"
)

type Config struct {
	Postgres  postgres.Config
	Mail      resend.Config
	Telemetry *telemetry.Config
}

func (c *Config) TelemetryConfig() *telemetry.Config { return c.Telemetry }

func RunWithConfig(ctx context.Context, pool *pgxpool.Pool, cfg Config) error {
	transport, err := resend.New(cfg.Mail)
	if err != nil {
		return err
	}
	return Run(ctx, pool, transport, cfg.Mail.WorkerLimit(), transport.Timeout())
}

func Run(ctx context.Context, pool *pgxpool.Pool, transport mailworker.Transport, maxWorkers int, sendTimeout time.Duration) error {
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := prepare.CheckSourceAccess(startup, pool); err != nil {
		return err
	}
	if err := mailworker.CheckAccess(startup, pool); err != nil {
		return err
	}
	if maxWorkers < 1 {
		maxWorkers = 1
	}
	r := jobs.NewRegistry()
	r.SetStopBudget(mailworker.DefaultSoftStop, mailworker.DefaultDrain)
	jobs.Register(r, mailenqueue.Queue, maxWorkers, &mailworker.Worker{
		Pool:        pool,
		Transport:   transport,
		PrepareTx:   prepare.Prepare,
		SendTimeout: sendTimeout,
	})
	return jobs.Run(ctx, pool, r)
}
