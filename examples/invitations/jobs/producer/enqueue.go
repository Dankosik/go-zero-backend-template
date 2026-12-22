package producer

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/jobs/enqueue"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
)

const (
	AccessSQL    = "SELECT " + mailenqueue.AccessSQL
	SendWindow   = 24 * time.Hour
	TemplateName = "invitation"
	TemplateV1   = int64(1)
	SourceKind   = "invitation"
)

func New() (func(context.Context, pgx.Tx, string) error, error) {
	client, err := enqueue.NewInserter()
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, tx pgx.Tx, id string) error {
		_, _, err := mailenqueue.RecordTx(ctx, tx, client, mailenqueue.Spec{
			DeliveryKey:     "invitation:" + id,
			SourceKind:      SourceKind,
			SourceID:        id,
			TemplateName:    TemplateName,
			TemplateVersion: TemplateV1,
			SendBy:          time.Now().UTC().Add(SendWindow),
		})
		return err
	}, nil
}
