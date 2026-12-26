package prepare

import (
	"context"
	"embed"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/jobs/intent"
	jobenqueue "example.com/backend/internal/platform/jobs/enqueue"
	mailtemplate "example.com/backend/internal/platform/mail/template"
	mailworker "example.com/backend/internal/platform/mail/worker"
)

//go:embed templates/*
var templateFiles embed.FS

type invitationTemplateData struct {
	InvitationID string
}

var templates = mustTemplates()

func mustTemplates() *mailtemplate.Set {
	set := mailtemplate.New()
	if err := set.AddFS(templateFiles, intent.TemplateName, intent.TemplateVersionV1, mailtemplate.Files{
		Subject: "templates/invitation.v1.subject.txt",
		Text:    "templates/invitation.v1.txt",
		HTML:    "templates/invitation.v1.html",
	}); err != nil {
		panic(err)
	}
	return set
}

func RenderInvitation(version int64, invitationID string) (mailtemplate.Rendered, error) {
	return templates.Render(intent.TemplateName, version, invitationTemplateData{InvitationID: invitationID})
}

func CheckSourceAccess(ctx context.Context, pool *pgxpool.Pool) error {
	var ok bool
	err := pool.QueryRow(ctx, `SELECT has_table_privilege('app.invitation_mail_source', 'SELECT')`).Scan(&ok)
	if err != nil || !ok {
		return jobenqueue.ErrAccess
	}
	return nil
}

func Prepare(ctx context.Context, tx pgx.Tx, d mailworker.Delivery) (mailworker.Prepared, error) {
	var email string
	var revoked bool
	err := tx.QueryRow(ctx, `SELECT email, access_revoked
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
	return Render(d, email)
}

func Render(d mailworker.Delivery, email string) (mailworker.Prepared, error) {
	rendered, err := templates.Render(d.TemplateName, d.TemplateVersion, invitationTemplateData{
		InvitationID: d.SourceID,
	})
	if err != nil {
		return mailworker.Prepared{}, err
	}
	return mailworker.Ready(email, rendered), nil
}
