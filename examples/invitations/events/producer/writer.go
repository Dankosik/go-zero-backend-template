package producer

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/invitations/events/contract"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/outbox/record"
)

const AccessSQL = "SELECT " + enqueue.InsertAccess + `
	AND has_column_privilege('app.outbox_publication', 'job_id', 'INSERT')
	AND has_column_privilege('app.outbox_publication', 'event_id', 'INSERT')
	AND has_column_privilege('app.outbox_publication', 'binding', 'INSERT')`

func Routes() outbox.Routes {
	return outbox.Routes{contract.Created: contract.Stream}
}

func Created(id, invitation string, at time.Time) (event.Message, error) {
	return contract.EncodeCreated(id, invitation, at)
}

func New() (func(context.Context, pgx.Tx, string) error, error) {
	client, err := enqueue.NewInserter()
	if err != nil {
		return nil, err
	}
	routes := Routes()
	return func(ctx context.Context, tx pgx.Tx, invitation string) error {
		id, err := uuid.NewV7()
		if err != nil {
			return err
		}
		msg, err := Created(id.String(), invitation, time.Now())
		if err != nil {
			return err
		}
		_, err = routes.Record(ctx, tx, client, msg)
		return err
	}, nil
}
