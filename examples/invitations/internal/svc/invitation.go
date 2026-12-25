package svc

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/internal/types"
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
		return sourceError(err)
	}
	if _, err := db.Exec(ctx, invitationSQL+" LIMIT 0", nil, nil, nil); err != nil {
		return sourceError(err)
	}
	return nil
}

func (inv Invitations) Get(parent context.Context, actor Actor, id string) (types.Invitation, error) {
	if !actor.valid() {
		return types.Invitation{}, ErrForbidden
	}
	ctx, cancel := correlation.OperationContext(parent, readTimeout)
	defer cancel()
	db := inv.db()
	conn, err := db.Acquire(ctx, acquireTimeout, slowAcquireThreshold)
	if err != nil {
		return types.Invitation{}, err
	}
	defer conn.Release()
	start := time.Now()
	rec, err := invitation(ctx, conn, actor, id)
	conn.Release()
	if err = db.Observe(ctx, "read", start, err); err != nil {
		if errors.Is(err, ErrNotFound) {
			return types.Invitation{}, ErrNotFound
		}
		return types.Invitation{}, sourceError(err)
	}
	if !rec.member.CanReadInvitation(actor, rec.target) {
		return types.Invitation{}, ErrForbidden
	}
	return rec.invitation, nil
}

func (inv Invitations) MailSource(parent context.Context, id string) (MailSource, error) {
	if !strict.ValidUUID(id) {
		return MailSource{}, ErrNotFound
	}
	ctx, cancel := correlation.OperationContext(parent, readTimeout)
	defer cancel()
	db := inv.db()
	conn, err := db.Acquire(ctx, acquireTimeout, slowAcquireThreshold)
	if err != nil {
		return MailSource{}, err
	}
	defer conn.Release()
	start := time.Now()
	var src MailSource
	err = conn.QueryRow(ctx, mailSourceSQL, id).Scan(&src.ID, &src.Email, &src.AccessRevoked)
	conn.Release()
	if errors.Is(err, pgx.ErrNoRows) {
		_ = db.Observe(ctx, "read", start, ErrNotFound)
		return MailSource{}, ErrNotFound
	}
	if err = db.Observe(ctx, "read", start, err); err != nil {
		return MailSource{}, sourceError(err)
	}
	return src, nil
}

type invitationRecord struct {
	invitation types.Invitation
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
