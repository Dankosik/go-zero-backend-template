package worker

import (
	"context"
	"embed"
	"net/mail"
	"strings"
	"time"
	"unicode"

	invmailv1 "example.com/backend/examples/invitations/rpc/gen/invitationsmailv1"
	"example.com/backend/internal/platform/jobs"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/mail/resend"
	mailtemplate "example.com/backend/internal/platform/mail/template"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/telemetry"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const maxSourceResponseBytes = 64 << 10

//go:embed templates/*
var templateFiles embed.FS

type SourceConfig struct {
	Target        string `json:"Target" yaml:"Target"`
	ServerName    string `json:"ServerName" yaml:"ServerName"`
	TimeoutMillis int64  `json:"TimeoutMillis" yaml:"TimeoutMillis"`
}

type Config struct {
	Postgres    postgres.Config
	Source      SourceConfig
	WorkloadTLS peer.TLS
	Mail        resend.Config
	Telemetry   *telemetry.Config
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
	conn, err := peer.ConnectWorkerTLS("invitations", maxSourceResponseBytes,
		local.Peer{Target: cfg.Source.Target, TimeoutMillis: cfg.Source.TimeoutMillis},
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
			return nil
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
			return prepare(ctx, source, d)
		},
		PrepareTimeout: prepareTimeout,
		SendTimeout:    sendTimeout,
	})
	return jobs.Run(ctx, pool, r)
}

func prepare(ctx context.Context, source invmailv1.InvitationsMailServiceClient, d mailworker.Delivery) (mailworker.Prepared, error) {
	reply, err := source.GetInvitationMailData(ctx, &invmailv1.GetInvitationMailDataRequest{
		InvitationId: new(d.SourceID),
	})
	if err != nil {
		switch status.Code(err) {
		case codes.NotFound:
			return mailworker.Cancel("not_found"), nil
		case codes.Canceled:
			if ctx.Err() == context.Canceled {
				return mailworker.Prepared{}, context.Canceled
			}
			return mailworker.Retry(jobs.ErrMailSourceUnavailable), nil
		default:
			return mailworker.Retry(jobs.ErrMailSourceUnavailable), nil
		}
	}
	if reply.GetInvitationId() != d.SourceID {
		return mailworker.Retry(jobs.ErrMailSourceUnavailable), nil
	}
	switch reply.GetStatus() {
	case invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_REVOKED:
		return mailworker.Cancel("revoked"), nil
	case invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_EXPIRED:
		return mailworker.Cancel("expired"), nil
	case invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_ACTIVE:
		recipient, ok := validRecipientEmail(reply.GetRecipientEmail())
		if !ok {
			return mailworker.Retry(jobs.ErrMailSourceUnavailable), nil
		}
		rendered, err := templates.Render(d.TemplateName, d.TemplateVersion, invitationTemplateData{
			InvitationID: d.SourceID,
		})
		if err != nil {
			return mailworker.Prepared{}, err
		}
		return mailworker.Ready(recipient, rendered), nil
	default:
		return mailworker.Retry(jobs.ErrMailSourceUnavailable), nil
	}
}

func validRecipientEmail(raw string) (string, bool) {
	if raw == "" || strings.TrimSpace(raw) != raw || strings.IndexFunc(raw, unicode.IsControl) >= 0 {
		return "", false
	}
	parsed, err := mail.ParseAddress(raw)
	if err != nil || parsed.Name != "" || parsed.Address != raw {
		return "", false
	}
	return parsed.Address, true
}
