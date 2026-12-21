package events

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"

	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/outbox"
	"example.com/backend/tests/adoption/invitations/testdata/events/contract"
	v1 "example.com/backend/tests/adoption/invitations/testdata/events/internal/gen/events/invitations/v1"
)

const AccessSQL = "SELECT " + enqueue.InsertAccess + `
	AND has_column_privilege('app.outbox_publication', 'job_id', 'INSERT')
	AND has_column_privilege('app.outbox_publication', 'event_id', 'INSERT')
	AND has_column_privilege('app.outbox_publication', 'binding', 'INSERT')`

func Routes() outbox.Routes {
	return outbox.Routes{contract.Created: contract.Stream}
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
		data, err := proto.Marshal(&v1.InvitationCreated{InvitationId: invitation})
		if err != nil {
			return err
		}
		msg, err := contract.Created.Encode(id.String(), invitation, 1, time.Now(), data)
		if err != nil {
			return err
		}
		_, err = routes.Record(ctx, tx, client, msg)
		return err
	}, nil
}
