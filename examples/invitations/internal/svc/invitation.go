package svc

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/internal/api"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/runtime/correlation"
	"example.com/backend/internal/platform/runtime/strict"
)

const accountSQL = `SELECT account_id FROM app.invitation_accounts WHERE issuer=$1 AND subject=$2`

const invitationSQL = `SELECT i.id, i.email, i.team_id, i.created_by, i.access_revoked,
		m.active, m.can_invite, m.can_read_invitations
	FROM app.invitations i
	JOIN app.team_members m ON m.team_id=i.team_id AND m.account_id=$2
	WHERE i.team_id=$1 AND i.id=$3`

const mailSourceSQL = `SELECT id::text, email, access_revoked FROM app.invitations WHERE id=$1`

type MailSource struct {
	ID            string
	Email         string
	AccessRevoked bool
}

func CheckInvitations(ctx context.Context, db *pgxpool.Pool) error {
	if _, err := db.Exec(ctx, accountSQL+" LIMIT 0", nil, nil); err != nil {
		return sourceError(ctx, err)
	}
	if _, err := db.Exec(ctx, invitationSQL+" LIMIT 0", nil, nil, nil); err != nil {
		return sourceError(ctx, err)
	}
	return nil
}

func (inv Invitations) Get(parent context.Context, actor Actor, id string) (api.Invitation, error) {
	if !actor.valid() {
		return api.Invitation{}, ErrForbidden
	}
	ctx, cancel := correlation.OperationContext(parent, readTimeout)
	defer cancel()
	rec, err := inv.db().Read(ctx, "read", func(conn *pgx.Conn) (invitationRecord, error) {
		rec, err := invitation(ctx, conn, actor, id)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return invitationRecord{}, sourceError(ctx, err)
		}
		return rec, err
	})
	if err != nil {
		return api.Invitation{}, err
	}
	if !rec.member.CanReadInvitation(actor, rec.target) {
		return api.Invitation{}, ErrForbidden
	}
	return rec.invitation, nil
}

func (inv Invitations) CheckMailSource(ctx context.Context) error {
	start := time.Now()
	_, err := inv.DB.Exec(ctx, mailSourceSQL+" LIMIT 0", nil)
	return inv.observer().Observe(ctx, "ready", start, err)
}

func (inv Invitations) MailSource(parent context.Context, id string) (MailSource, error) {
	if !strict.ValidUUID(id) {
		return MailSource{}, ErrNotFound
	}
	ctx, cancel := correlation.OperationContext(parent, readTimeout)
	defer cancel()
	return inv.db().Read(ctx, "read", func(conn *pgx.Conn) (MailSource, error) {
		var src MailSource
		err := conn.QueryRow(ctx, mailSourceSQL, id).Scan(&src.ID, &src.Email, &src.AccessRevoked)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return MailSource{}, sourceError(ctx, err)
		}
		return src, err
	})
}

type invitationRecord struct {
	invitation api.Invitation
	member     Membership
	target     InvitationAccess
}

func invitation(ctx context.Context, db idempotency.RowQuerier, actor Actor, id string) (invitationRecord, error) {
	var rec invitationRecord
	err := db.QueryRow(ctx, invitationSQL, actor.TenantID, actor.PrincipalID, id).Scan(
		&rec.invitation.ID, &rec.invitation.Email, &rec.target.TeamID, &rec.target.CreatedBy, &rec.target.AccessRevoked,
		&rec.member.Active, &rec.member.CanInvite, &rec.member.CanRead)
	if errors.Is(err, pgx.ErrNoRows) {
		return invitationRecord{}, ErrNotFound
	}
	if err != nil {
		return invitationRecord{}, err
	}
	return rec, nil
}
