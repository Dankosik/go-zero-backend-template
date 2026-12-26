package svc

import (
	"context"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/invitations/internal/api"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/correlation"
)

// CreateInvitationScope identifies the same receipt for request logs and replay.
func (a Actor) CreateInvitationScope(key string) idempotency.Scope {
	return idempotency.Scope{
		TenantID:    a.TenantID,
		PrincipalID: a.PrincipalID,
		Operation:   string(CreateInvitation),
		Key:         key,
	}
}

func (inv Invitations) Create(parent context.Context, actor Actor, key, email string) (api.Created, idempotency.Outcome, error) {
	if !actor.valid() {
		return api.Created{}, "", ErrForbidden
	}
	scope := actor.CreateInvitationScope(key)
	op, cancel := correlation.OperationContext(parent, writeTimeout)
	defer cancel()
	prepare := func(ctx context.Context, tx pgx.Tx) (command.Candidate[api.Created], error) {
		if err := RecheckCreateTx(ctx, tx, actor); err != nil {
			return command.Candidate[api.Created]{}, err
		}
		created := api.Created{ID: uuid.New().String()}
		candidateReceipt, err := receipt(created, email)
		if err != nil {
			return command.Candidate[api.Created]{}, err
		}
		return command.Candidate[api.Created]{
			Value: created, Receipt: candidateReceipt,
			Apply: func(ctx context.Context, tx pgx.Tx, created api.Created) error {
				return inv.insert(ctx, tx, actor, created.ID, email)
			},
		}, nil
	}
	return command.Run(op, inv.db(), scope, ErrForbidden, prepare,
		func(ctx context.Context, db idempotency.RowQuerier, saved idempotency.Receipt) (api.Created, error) {
			return replay(ctx, db, actor, saved, email)
		})
}

func (inv Invitations) insert(ctx context.Context, tx pgx.Tx, actor Actor, id, email string) error {
	tag, err := tx.Exec(ctx, `INSERT INTO app.invitations (id, team_id, created_by, email)
		VALUES ($1, $2, $3, $4)`, id, actor.TenantID, actor.PrincipalID, email)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return postgres.ErrTarget
	}
	if inv.AfterCreate != nil {
		return inv.AfterCreate(ctx, tx, id)
	}
	return nil
}
