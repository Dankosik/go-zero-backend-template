package worker

import (
	"context"
	"embed"
	"errors"
	"time"

	"example.com/backend/internal/platform/jobs"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/mail/resend"
	mailtemplate "example.com/backend/internal/platform/mail/template"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed templates/*
var templateFiles embed.FS

type Config struct {
	Postgres  postgres.Config
	Mail      resend.Config
	Telemetry *telemetry.Config
}

func (c *Config) TelemetryConfig() *telemetry.Config { return c.Telemetry }

type invitationTemplateData struct {
	InvitationID string
}

var templates = mustTemplates()

func mustTemplates() *mailtemplate.Set {
	set := mailtemplate.New()
	if err := set.AddFS(templateFiles, "invitation", 1,
		"templates/invitation.v1.subject.txt",
		"templates/invitation.v1.txt",
		"templates/invitation.v1.html",
	); err != nil {
		panic(err)
	}
	return set
}

func RenderInvitation(version int64, invitationID string) (mailtemplate.Rendered, error) {
	return templates.Render("invitation", version, invitationTemplateData{InvitationID: invitationID})
}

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
	var sourceOK bool
	err := pool.QueryRow(startup, `SELECT has_table_privilege('app.invitation_mail_source', 'SELECT')`).Scan(&sourceOK)
	if err != nil || !sourceOK {
		return jobs.ErrAccess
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
		Pool:      pool,
		Transport: transport,
		Prepare: func(ctx context.Context, d mailworker.Delivery) (mailworker.Prepared, error) {
			return prepare(ctx, pool, d)
		},
		SendTimeout: sendTimeout,
	})
	return jobs.Run(ctx, pool, r)
}

func prepare(ctx context.Context, pool *pgxpool.Pool, d mailworker.Delivery) (mailworker.Prepared, error) {
	var email string
	var revoked bool
	err := pool.QueryRow(ctx, `SELECT email, access_revoked
		FROM app.invitation_mail_source
		WHERE id = $1`, d.SourceID).Scan(&email, &revoked)
	if errors.Is(err, pgx.ErrNoRows) {
		return mailworker.Cancel("not_found"), nil
	}
	if err != nil {
		return mailworker.Prepared{}, err
	}
	if revoked {
		return mailworker.Cancel("revoked"), nil
	}
	rendered, err := templates.Render(d.TemplateName, d.TemplateVersion, invitationTemplateData{
		InvitationID: d.SourceID,
	})
	if err != nil {
		return mailworker.Prepared{}, err
	}
	return mailworker.Ready(email, rendered), nil
}
