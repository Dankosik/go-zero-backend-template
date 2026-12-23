package audit

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/invitations/events/contract"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
)

var applyHandler = inbox.Handle(contract.DecodeCreated, record)

func Apply(ctx context.Context, tx pgx.Tx, d inbox.Delivery) error {
	return applyHandler(ctx, tx, d)
}

func record(ctx context.Context, tx pgx.Tx, d inbox.Delivery, id event.Identity, created contract.InvitationCreated) error {
	tag, err := tx.Exec(ctx, `INSERT INTO app.invitation_created (logical_consumer,event_id,invitation_id)
        VALUES ($1,$2,$3)`, d.LogicalConsumer, id.ID, created.InvitationID)
	if err == nil && tag.RowsAffected() != 1 {
		return errors.New("missing invitation audit entry")
	}
	return err
}
