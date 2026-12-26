package svc

import (
	"context"
	"net/http"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/invitations/internal/api"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
)

func (a Actor) CreateInvitationScope(key string) idempotency.Scope {
	return idempotency.Scope{
		TenantID:    a.TenantID,
		PrincipalID: a.PrincipalID,
		Operation:   string(CreateInvitation),
		Key:         key,
	}
}

func (inv Invitations) Create(parent context.Context, actor Actor, key, email string) (api.Created, idempotency.Outcome, error) {
	return command.Run(parent, inv.db(), command.Op[api.Created]{
		Scope:       actor.CreateInvitationScope(key),
		Timeout:     writeTimeout,
		Message:     "create invitation",
		Denied:      ErrForbidden,
		TimedOut:    ErrDependencyTimeout,
		Unavailable: ErrDependencyUnavailable,
		CheckBeforeLookup: func() error {
			if !actor.valid() || !CanInviteEmail(email) {
				return ErrForbidden
			}
			return nil
		},
		PrepareCandidateTx: func(ctx context.Context, tx pgx.Tx) (api.Created, idempotency.Receipt, error) {
			if err := RecheckCreateTx(ctx, tx, actor); err != nil {
				return api.Created{}, idempotency.Receipt{}, err
			}
			created := api.Created{ID: uuid.New().String()}
			candidateReceipt, err := receipt(http.StatusCreated, email, created)
			return created, candidateReceipt, err
		},
		ApplyWinnerTx: func(ctx context.Context, tx pgx.Tx, created api.Created) error {
			return inv.insert(ctx, tx, actor, created.ID, email)
		},
		Replay: func(ctx context.Context, db idempotency.RowQuerier, saved idempotency.Receipt) (api.Created, error) {
			return replay(ctx, db, actor, saved, email)
		},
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
	if inv.enqueueDeliveryTx != nil {
		return inv.enqueueDeliveryTx(ctx, tx, id)
	}
	return nil
}
