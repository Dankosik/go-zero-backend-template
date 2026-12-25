package svc

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/runtime/correlation"
)

const membershipSQL = `SELECT active, can_invite, can_read_invitations
	FROM app.team_members WHERE team_id=$1 AND account_id=$2`

const lockMembershipSQL = membershipSQL + " FOR SHARE"

func CheckMembership(ctx context.Context, db *pgxpool.Pool) error {
	_, err := db.Exec(ctx, lockMembershipSQL+" LIMIT 0", nil, nil)
	if err != nil {
		return sourceError(err)
	}
	return nil
}

func ReadMembership(parent context.Context, db *pgxpool.Pool, actor Actor) (Membership, error) {
	ctx, cancel := correlation.OperationContext(parent, readTimeout)
	defer cancel()
	obs := (Invitations{DB: db}).db()
	conn, err := obs.Acquire(ctx, acquireTimeout, slowAcquireThreshold)
	if err != nil {
		return Membership{}, sourceError(err)
	}
	defer conn.Release()
	start := time.Now()
	var m Membership
	err = conn.QueryRow(ctx, membershipSQL, actor.TenantID, actor.PrincipalID).Scan(&m.Active, &m.CanInvite, &m.CanRead)
	conn.Release()
	if err != nil {
		observed := err
		if errors.Is(err, pgx.ErrNoRows) {
			observed = ErrForbidden
		}
		_ = obs.Observe(ctx, "membership", start, observed)
		if errors.Is(err, pgx.ErrNoRows) {
			return Membership{}, ErrForbidden
		}
		return Membership{}, sourceError(err)
	}
	_ = obs.Observe(ctx, "membership", start, nil)
	return m, nil
}

func RecheckCreateTx(ctx context.Context, tx pgx.Tx, actor Actor) error {
	m, err := scanMembership(tx.QueryRow(ctx, lockMembershipSQL, actor.TenantID, actor.PrincipalID))
	if err != nil {
		return err
	}
	if !m.Allows(CreateInvitation) {
		return ErrForbidden
	}
	return nil
}

func scanMembership(row pgx.Row) (Membership, error) {
	var m Membership
	err := row.Scan(&m.Active, &m.CanInvite, &m.CanRead)
	if errors.Is(err, pgx.ErrNoRows) {
		return Membership{}, ErrForbidden
	}
	if err != nil {
		return Membership{}, sourceError(err)
	}
	return m, nil
}

func sourceError(err error) error {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrDependencyTimeout) {
		return ErrSourceTimeout
	}
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	return ErrSourceUnavailable
}
