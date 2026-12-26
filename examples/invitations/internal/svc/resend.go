package svc

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/internal/notice"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/strict"
)

type ResendAccepted struct {
	InvitationID string `json:"invitation_id"`
	RequestID    string `json:"request_id"`
}

func (inv Invitations) resend(parent context.Context, actor Actor, key, invitationID string) (ResendAccepted, idempotency.Outcome, error) {
	return command.Run(parent, inv.db(), command.Op[ResendAccepted]{
		Scope:       actor.InvitationScope(ResendInvitation, key),
		Timeout:     writeTimeout,
		Message:     "resend invitation",
		Denied:      ErrForbidden,
		TimedOut:    ErrDependencyTimeout,
		Unavailable: ErrDependencyUnavailable,
		CheckBeforeLookup: func() error {
			if !actor.valid() || !strict.ValidUUID(invitationID) {
				return ErrForbidden
			}
			return nil
		},
		PrepareCandidateTx: func(context.Context, pgx.Tx) (ResendAccepted, idempotency.Receipt, error) {
			accepted := ResendAccepted{InvitationID: invitationID, RequestID: uuid.New().String()}
			candidate, err := resendReceipt.encode(invitationID, accepted)
			return accepted, candidate, err
		},
		ApplyWinnerTx: func(ctx context.Context, tx pgx.Tx, accepted ResendAccepted) error {
			if err := authorizeAndClaimResendSlot(ctx, tx, actor, accepted.InvitationID); err != nil {
				return err
			}
			return inv.enqueueMailTx(ctx, tx, notice.Resend(accepted.InvitationID, accepted.RequestID))
		},
		Replay: func(ctx context.Context, db idempotency.RowQuerier, saved idempotency.Receipt) (ResendAccepted, error) {
			accepted, err := resendReceipt.decodeResponse(saved)
			if err != nil || !strict.ValidUUID(accepted.InvitationID) || !strict.ValidUUID(accepted.RequestID) {
				return ResendAccepted{}, idempotency.ErrUnresolved
			}
			if err := authorizeReplay(ctx, db, actor, ResendInvitation, accepted.InvitationID); err != nil {
				return ResendAccepted{}, err
			}
			_, err = saved.Match(func(version int, intent jsontext.Value) (bool, error) {
				original, err := decodeIntentV1(version, intent)
				if err != nil || original != accepted.InvitationID {
					return false, idempotency.ErrUnresolved
				}
				return original == invitationID, nil
			})
			return accepted, err
		},
	})
}

func CheckResendAccess(ctx context.Context, pool *pgxpool.Pool) error {
	observer := postgres.Observer{Pool: pool, Message: "invitation resend"}
	return observer.CheckPredicate(ctx, "delivery", `SELECT has_table_privilege('app.invitation_resend_source', 'SELECT')
			AND has_table_privilege('app.invitation_resends', 'SELECT')
			AND has_table_privilege('app.invitation_resends', 'INSERT')
			AND has_column_privilege('app.invitation_resends', 'requested_at', 'UPDATE')`)
}

func authorizeAndClaimResendSlot(ctx context.Context, tx pgx.Tx, actor Actor, id string) error {
	var target InvitationAccess
	var member Membership
	err := tx.QueryRow(ctx, `SELECT i.team_id, i.created_by, i.access_revoked,
			m.active, m.can_invite, m.can_read_invitations
		FROM app.invitation_resend_source i
		JOIN app.team_members m ON m.team_id=i.team_id AND m.account_id=$2
		WHERE i.team_id=$1 AND i.id=$3 FOR SHARE OF m`, actor.TenantID, actor.PrincipalID, id).
		Scan(&target.TeamID, &target.CreatedBy, &target.AccessRevoked, &member.Active, &member.CanInvite, &member.CanRead)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrForbidden
	}
	if err != nil {
		return sourceError(ctx, err)
	}
	if !member.allowsInvitationAction(ResendInvitation, actor, target) {
		return ErrForbidden
	}
	tag, err := tx.Exec(ctx, `INSERT INTO app.invitation_resends (invitation_id) VALUES ($1)
		ON CONFLICT (invitation_id) DO UPDATE SET requested_at = clock_timestamp()
		WHERE app.invitation_resends.requested_at <= clock_timestamp() - interval '1 minute'`, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrResendLimited
	}
	return nil
}
