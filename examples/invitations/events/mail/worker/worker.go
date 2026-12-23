package worker

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	mailsource "example.com/backend/examples/invitations/events/mail/source"
	invmailv1 "example.com/backend/examples/invitations/rpc/gen/invitationsmailv1"
	"example.com/backend/internal/platform/jobs"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/mail/resend"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/peer/rpctls"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry"
)

const maxSourceResponseBytes = 64 << 10

type SourceConfig = mailsource.Config

type Config struct {
	Postgres    postgres.Config
	Source      SourceConfig
	WorkloadTLS rpctls.TLS
	Mail        resend.Config
	Telemetry   *telemetry.Config
}

func (c *Config) TelemetryConfig() *telemetry.Config { return c.Telemetry }

func RunWithConfig(ctx context.Context, pool *pgxpool.Pool, cfg Config) error {
	transport, err := resend.New(cfg.Mail)
	if err != nil {
		return err
	}
	prepareTimeout := time.Duration(cfg.Source.TimeoutMillis) * time.Millisecond
	if cfg.Source.TimeoutMillis < 100 || (&mailworker.Worker{
		Pool:      pool,
		Transport: transport,
		Prepare: func(context.Context, mailworker.Delivery) (mailworker.Prepared, error) {
			return mailworker.Prepared{}, nil
		},
		PrepareTimeout: prepareTimeout,
		SendTimeout:    transport.Timeout(),
	}).ValidateWorker() != nil {
		return jobs.ErrConfig
	}
	conn, err := rpcclient.ConnectWorkerTLS("invitations", maxSourceResponseBytes,
		rpcclient.Target{Target: cfg.Source.Target, TimeoutMillis: cfg.Source.TimeoutMillis},
		cfg.WorkloadTLS, cfg.Source.ServerName,
	)
	if err != nil {
		return jobs.ErrConfig
	}
	defer func() { _ = conn.Close() }()
	source := invmailv1.NewInvitationsMailServiceClient(conn)
	return Run(ctx, pool, transport, source, cfg.Mail.WorkerLimit(), prepareTimeout, transport.Timeout())
}

func Run(ctx context.Context, pool *pgxpool.Pool, transport mailworker.Transport,
	source invmailv1.InvitationsMailServiceClient, maxWorkers int, prepareTimeout, sendTimeout time.Duration,
) error {
	if source == nil {
		return jobs.ErrRegistry
	}
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	err := mailworker.CheckAccess(startup, pool)
	cancel()
	if err != nil {
		if ctx.Err() != nil {
			return nil //nolint:nilerr // clean exit when parent context cancels startup
		}
		return err
	}
	if maxWorkers < 1 {
		maxWorkers = 1
	}
	r := jobs.NewRegistry()
	r.SetStopBudget(mailworker.DefaultSoftStop, mailworker.DefaultDrain)
	jobs.Register(r, mailenqueue.Queue, maxWorkers, &mailworker.Worker{
		Pool:      pool,
		Transport: transport,
		Prepare: func(ctx context.Context, d mailworker.Delivery) (mailworker.Prepared, error) {
			return mailsource.Prepare(ctx, source, d)
		},
		PrepareTimeout: prepareTimeout,
		SendTimeout:    sendTimeout,
	})
	return jobs.Run(ctx, pool, r)
}
