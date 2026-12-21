//go:build messaging

package invitationtest

import (
	"context"
	"encoding/json"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/tests/adoption/invitations/internal/svc"
	"example.com/backend/tests/adoption/invitations/internal/types"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func DeferComparison(int, json.RawMessage) (bool, error) {
	return true, nil
}

func SaveTx(ctx context.Context, tx pgx.Tx, scope idempotency.Scope, email string) (idempotency.Receipt, bool, error) {
	actor := svc.Actor{TenantID: scope.TenantID, PrincipalID: scope.PrincipalID}
	if err := svc.RecheckCreateTx(ctx, tx, actor); err != nil {
		return idempotency.Receipt{}, false, err
	}
	created := types.Created{ID: uuid.NewString()}
	response, err := json.Marshal(created)
	if err != nil {
		return idempotency.Receipt{}, false, err
	}
	intent, err := json.Marshal(email)
	if err != nil {
		return idempotency.Receipt{}, false, err
	}
	saved, inserted, err := idempotency.SaveTx(ctx, tx, scope, idempotency.Receipt{
		ComparisonVersion: 1, Intent: intent, ResponseVersion: 1, HTTPStatus: 201, Response: response,
	}, DeferComparison)
	if err != nil || !inserted {
		return saved, false, err
	}
	_, err = tx.Exec(ctx, `INSERT INTO app.invitations (team_id, id, created_by, email)
		VALUES ($1, $2, $3, $4)`, actor.TenantID, created.ID, actor.PrincipalID, email)
	if err != nil {
		return idempotency.Receipt{}, false, err
	}
	return saved, true, nil
}
