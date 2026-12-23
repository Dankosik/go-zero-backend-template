package prepare

import (
	"context"
	"embed"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	jobenqueue "example.com/backend/internal/platform/jobs/enqueue"
	mailtemplate "example.com/backend/internal/platform/mail/template"
	mailworker "example.com/backend/internal/platform/mail/worker"
)

//go:embed templates/*
var templateFiles embed.FS

type bookingTemplateData struct {
	ReservationID string
	Office        string
	Room          string
}

var templates = mustTemplates()

func mustTemplates() *mailtemplate.Set {
	set := mailtemplate.New()
	if err := set.AddFS(templateFiles, "booking_confirmation", 1, mailtemplate.Files{
		Subject: "templates/booking_confirmation.v1.subject.txt",
		Text:    "templates/booking_confirmation.v1.txt",
		HTML:    "templates/booking_confirmation.v1.html",
	}); err != nil {
		panic(err)
	}
	return set
}

func RenderConfirmation(version int64, reservationID, office, room string) (mailtemplate.Rendered, error) {
	return templates.Render("booking_confirmation", version, bookingTemplateData{
		ReservationID: reservationID,
		Office:        office,
		Room:          room,
	})
}

func CheckSourceAccess(ctx context.Context, pool *pgxpool.Pool) error {
	var ok bool
	err := pool.QueryRow(ctx, `SELECT has_table_privilege('app.booking_mail_source', 'SELECT')`).Scan(&ok)
	if err != nil || !ok {
		return jobenqueue.ErrAccess
	}
	return nil
}

func Prepare(ctx context.Context, tx pgx.Tx, d mailworker.Delivery) (mailworker.Prepared, error) {
	var (
		email    *string
		office   string
		room     string
		eligible bool
	)
	err := tx.QueryRow(ctx, `SELECT email, office, room, still_eligible
		FROM app.booking_mail_source
		WHERE reservation_id = $1`, d.SourceID).Scan(&email, &office, &room, &eligible)
	if errors.Is(err, pgx.ErrNoRows) {
		return mailworker.Cancel("reservation_inactive"), nil
	}
	if err != nil {
		return mailworker.Prepared{}, err
	}
	if !eligible {
		return mailworker.Cancel("room_access_revoked"), nil
	}
	if email == nil || strings.TrimSpace(*email) == "" {
		return mailworker.Retry(mailworker.ErrRecipientMissing), nil
	}
	rendered, err := templates.Render(d.TemplateName, d.TemplateVersion, bookingTemplateData{
		ReservationID: d.SourceID,
		Office:        office,
		Room:          room,
	})
	if err != nil {
		return mailworker.Prepared{}, err
	}
	return mailworker.Ready(*email, rendered), nil
}
