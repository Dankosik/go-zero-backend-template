package worker

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	mailsource "example.com/backend/examples/invitations/events/mail/source"
	invmailv1 "example.com/backend/examples/invitations/rpc/gen/invitationsmailv1"
	"example.com/backend/internal/platform/jobs"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/mail/resend"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/peer/rpctls"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry"
)

const (
	defaultMaxWorkers = 2
	maxWorkersLimit   = 10
)

type SourceConfig = mailsource.Config

type Config struct {
	Postgres    postgres.Config   `yaml:"Postgres"`
	Source      SourceConfig      `yaml:"Source"`
	WorkloadTLS rpctls.TLS        `yaml:"WorkloadTLS"`
	Mail        resend.Config     `yaml:"Mail"`
	MaxWorkers  int               `yaml:"MaxWorkers"`
	Telemetry   *telemetry.Config `yaml:"Telemetry"`
}

func RunWithConfig(ctx context.Context, pool *pgxpool.Pool, cfg Config) error {
	if pool == nil || cfg.MaxWorkers < 0 || cfg.MaxWorkers > maxWorkersLimit {
		return jobs.ErrConfig
	}
	sender, err := resend.New(cfg.Mail)
	if err != nil {
		if errors.Is(err, resend.ErrConfig) {
			return fmt.Errorf("%w: %w", jobs.ErrConfig, err)
		}
		return err
	}
	defer sender.CloseIdleConnections()
	prepareTimeout := cfg.Source.Timeout()
	if mailworker.ValidateTimeouts(prepareTimeout, sender.Timeout()) != nil {
		return jobs.ErrConfig
	}
	conn, err := mailsource.Connect(cfg.Source, cfg.WorkloadTLS)
	if err != nil {
		return jobs.ErrConfig
	}
	defer func() { _ = conn.Close() }()
	source := invmailv1.NewInvitationsMailServiceClient(conn)
	return Run(ctx, pool, sender, source, cmp.Or(cfg.MaxWorkers, defaultMaxWorkers), prepareTimeout, sender.Timeout())
}

func Run(ctx context.Context, pool *pgxpool.Pool, sender mailworker.Sender,
	source invmailv1.InvitationsMailServiceClient, maxWorkers int, prepareTimeout, sendTimeout time.Duration,
) error {
	if pool == nil || source == nil || maxWorkers < 0 {
		return jobs.ErrRegistry
	}
	w := &mailworker.Worker{
		Pool:   pool,
		Sender: sender,
		Prepare: func(ctx context.Context, d mailworker.Delivery) (mailworker.Prepared, error) {
			return mailsource.Prepare(ctx, source, d)
		},
		PrepareTimeout: prepareTimeout,
		SendTimeout:    sendTimeout,
	}
	if err := w.ValidateWorker(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	err := mailworker.CheckAccess(startup, pool)
	cancel()
	if err != nil {
		return cmp.Or(ctx.Err(), err)
	}
	r := jobs.NewRegistry()
	r.SetStopBudget(mailworker.DefaultSoftStop, mailworker.DefaultDrain)
	jobs.Register(r, mailenqueue.Queue, cmp.Or(maxWorkers, 1), w)
	return jobs.Run(ctx, pool, r)
}
