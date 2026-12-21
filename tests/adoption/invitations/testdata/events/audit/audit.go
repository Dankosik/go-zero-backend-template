package audit

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox"
	"example.com/backend/tests/adoption/invitations/testdata/events/contract"
	v1 "example.com/backend/tests/adoption/invitations/testdata/events/internal/gen/events/invitations/v1"
)

var Apply = inbox.Handle(decode, record)

func decode(msg event.Message) (event.Identity, string, error) {
	id, err := contract.Created.Parse(msg)
	if err != nil {
		return event.Identity{}, "", err
	}
	var data v1.InvitationCreated
	invitation, err := uuid.Parse(id.Entity)
	if err != nil || invitation == uuid.Nil || invitation.String() != id.Entity || id.Revision != 1 ||
		proto.Unmarshal(msg.Data, &data) != nil || data.InvitationId != id.Entity {
		return event.Identity{}, "", event.ErrInvalid
	}
	return id, data.InvitationId, nil
}

func record(ctx context.Context, tx pgx.Tx, d inbox.Delivery, id event.Identity, invitation string) error {
	tag, err := tx.Exec(ctx, `INSERT INTO app.invitation_created (logical_consumer,event_id,invitation_id)
        VALUES ($1,$2,$3)`, d.LogicalConsumer, id.ID, invitation)
	if err == nil && tag.RowsAffected() != 1 {
		return errors.New("missing invitation audit entry")
	}
	return err
}
