package svc

import (
	"context"
	"errors"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/tests/adoption/invitations/internal/types"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const accountSQL = `SELECT account_id FROM app.invitation_accounts WHERE issuer=$1 AND subject=$2`

const invitationSQL = `SELECT i.id, i.email, i.team_id, i.created_by, i.access_revoked,
		m.active, m.can_invite, m.can_read_invitations
	FROM app.invitations i
	JOIN app.team_members m ON m.team_id=i.team_id AND m.account_id=$2
	WHERE i.team_id=$1 AND i.id=$3`

func CheckInvitations(ctx context.Context, db *pgxpool.Pool) error {
	if _, err := db.Exec(ctx, accountSQL+" LIMIT 0", nil, nil); err != nil {
		return sourceError(err)
	}
	if _, err := db.Exec(ctx, invitationSQL+" LIMIT 0", nil, nil, nil); err != nil {
		return sourceError(err)
	}
	return nil
}

func Get(ctx context.Context, db idempotency.RowQuerier, actor Actor, id string) (types.Invitation, error) {
	result, member, target, err := invitation(ctx, db, actor, id)
	if err != nil {
		return types.Invitation{}, err
	}
	if !member.CanReadInvitation(actor, target) {
		return types.Invitation{}, ErrForbidden
	}
	return result, nil
}

func invitation(ctx context.Context, db idempotency.RowQuerier, actor Actor, id string) (types.Invitation, Membership, InvitationAccess, error) {
	var result types.Invitation
	var member Membership
	var target InvitationAccess
	err := db.QueryRow(ctx, invitationSQL, actor.TenantID, actor.PrincipalID, id).Scan(
		&result.ID, &result.Email, &target.TeamID, &target.CreatedBy, &target.AccessRevoked,
		&member.Active, &member.CanInvite, &member.CanRead)
	if errors.Is(err, pgx.ErrNoRows) {
		return types.Invitation{}, Membership{}, InvitationAccess{}, ErrNotFound
	}
	if err != nil {
		return types.Invitation{}, Membership{}, InvitationAccess{}, sourceError(err)
	}
	return result, member, target, nil
}
