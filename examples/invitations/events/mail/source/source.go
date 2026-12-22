package source

import (
	"context"
	"net/mail"
	"strings"
	"unicode"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/invitations/jobs/prepare"
	invmailv1 "example.com/backend/examples/invitations/rpc/gen/invitationsmailv1"
	jobs "example.com/backend/internal/platform/jobs/enqueue"
	mailworker "example.com/backend/internal/platform/mail/worker"
)

type Config struct {
	Target        string `json:"Target" yaml:"Target"`
	ServerName    string `json:"ServerName" yaml:"ServerName"`
	TimeoutMillis int64  `json:"TimeoutMillis" yaml:"TimeoutMillis"`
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
		return prepare.Render(d, recipient)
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
