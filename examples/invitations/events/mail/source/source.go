package source

import (
	"context"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/invitations/jobs/prepare"
	invmailv1 "example.com/backend/examples/invitations/rpc/gen/invitationsmailv1"
	jobs "example.com/backend/internal/platform/jobs/enqueue"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/peer/rpctls"
	"example.com/backend/internal/platform/runtime/strict"
)

const (
	maxResponseBytes = 64 << 10
	minTimeoutMillis = 100
)

type Config struct {
	Target        string `json:"Target" yaml:"Target"`
	ServerName    string `json:"ServerName" yaml:"ServerName"`
	TimeoutMillis int64  `json:"TimeoutMillis" yaml:"TimeoutMillis"`
}

func (c Config) Timeout() time.Duration {
	return time.Duration(c.TimeoutMillis) * time.Millisecond
}

func Connect(cfg Config, tlsCfg rpctls.TLS) (*grpc.ClientConn, error) {
	if cfg.TimeoutMillis < minTimeoutMillis || cfg.TimeoutMillis > mailworker.MaxPrepareTimeout.Milliseconds() {
		return nil, jobs.ErrConfig
	}
	return rpcclient.ConnectWorkerTLS("invitations", maxResponseBytes,
		rpcclient.Target{Target: cfg.Target, TimeoutMillis: cfg.TimeoutMillis},
		tlsCfg, cfg.ServerName,
	)
}

func Prepare(ctx context.Context, source invmailv1.InvitationsMailServiceClient, d mailworker.Delivery) (mailworker.Prepared, error) {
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
			return mailworker.Retry(mailworker.ErrSourceUnavailable), nil
		default:
			return mailworker.Retry(mailworker.ErrSourceUnavailable), nil
		}
	}
	if reply.GetInvitationId() != d.SourceID {
		return mailworker.Retry(mailworker.ErrSourceUnavailable), nil
	}
	switch reply.GetStatus() {
	case invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_REVOKED:
		return mailworker.Cancel("revoked"), nil
	case invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_EXPIRED:
		return mailworker.Cancel("expired"), nil
	case invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_ACTIVE:
		recipient := reply.GetRecipientEmail()
		if !strict.ValidBareEmail(recipient) {
			return mailworker.Retry(mailworker.ErrSourceUnavailable), nil
		}
		return prepare.Render(d, recipient)
	default:
		return mailworker.Retry(mailworker.ErrSourceUnavailable), nil
	}
}
