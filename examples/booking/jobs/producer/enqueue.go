package producer

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/jobs/enqueue"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/postgres"
)

const (
	AccessSQL    = "SELECT " + mailenqueue.AccessSQL
	SendWindow   = time.Hour
	TemplateName = "booking_confirmation"
	TemplateV1   = int64(1)
	SourceKind   = "booking_confirmation"
)

func New() (func(context.Context, pgx.Tx, string) error, error) {
	client, err := enqueue.NewInserter()
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, tx pgx.Tx, reservationID string) error {
		_, created, err := mailenqueue.RecordTx(ctx, tx, client, mailenqueue.Spec{
			DeliveryKey:     "booking_confirmation:" + reservationID,
			SourceKind:      SourceKind,
			SourceID:        reservationID,
			TemplateName:    TemplateName,
			TemplateVersion: TemplateV1,
			SendBy:          time.Now().UTC().Add(SendWindow),
		})
		if err == nil && !created {
			return postgres.ErrTarget
		}
		return err
	}, nil
}
