package producer

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/invitations/jobs/intent"
	"example.com/backend/internal/platform/jobs/enqueue"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/postgres"
)

const AccessSQL = "SELECT " + mailenqueue.AccessSQL

func New() (func(context.Context, pgx.Tx, string) error, error) {
	client, err := enqueue.NewInserter()
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, tx pgx.Tx, id string) error {
		created, err := mailenqueue.RecordTx(ctx, tx, client, intent.DeliverySpec(id, time.Now().UTC()))
		if err == nil && !created {
			return postgres.ErrTarget
		}
		return err
	}, nil
}
