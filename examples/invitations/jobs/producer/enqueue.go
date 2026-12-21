package producer

import (
	"context"

	"example.com/backend/internal/platform/jobs/enqueue"
	"github.com/jackc/pgx/v5"
)

const AccessSQL = "SELECT " + enqueue.InsertAccess + `
	AND has_column_privilege('app.invitation_dispatch', 'invitation_id', 'INSERT')`

type Dispatch struct {
	InvitationID string `json:"invitation_id"`
}

func (Dispatch) Kind() string { return "invitation_dispatch_v1" }

func New() (func(context.Context, pgx.Tx, string) error, error) {
	client, err := enqueue.NewInserter()
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, tx pgx.Tx, id string) error {
		if _, err := tx.Exec(ctx, "INSERT INTO app.invitation_dispatch (invitation_id) VALUES ($1)", id); err != nil {
			return err
		}
		_, err := client.InsertTx(ctx, tx, Dispatch{InvitationID: id}, nil)
		return err
	}, nil
}
