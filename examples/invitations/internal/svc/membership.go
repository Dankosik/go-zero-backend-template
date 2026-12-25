package svc

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/correlation"
)

const membershipSQL = `SELECT active, can_invite, can_read_invitations
	FROM app.team_members WHERE team_id=$1 AND account_id=$2`

const lockMembershipSQL = membershipSQL + " FOR SHARE"

type sourceFailureError struct {
	sentinel error
	cause    error
}

func (e sourceFailureError) Error() string {
	return e.sentinel.Error()
}

func (e sourceFailureError) Unwrap() []error {
	return []error{e.sentinel, e.cause}
}

func CheckMembership(ctx context.Context, db *pgxpool.Pool) error {
	_, err := db.Exec(ctx, lockMembershipSQL+" LIMIT 0", nil, nil)
	if err != nil {
		return sourceError(ctx, err)
	}
	return nil
}

func ReadMembership(parent context.Context, db *pgxpool.Pool, actor Actor) (Membership, error) {
	ctx, cancel := correlation.OperationContext(parent, readTimeout)
	defer cancel()
	obs := (Invitations{DB: db}).db()
	conn, err := obs.Acquire(ctx, acquireTimeout, slowAcquireThreshold)
	if err != nil {
		return Membership{}, sourceError(ctx, err)
	}
	defer conn.Release()
	start := time.Now()
	var m Membership
	err = conn.QueryRow(ctx, membershipSQL, actor.TenantID, actor.PrincipalID).Scan(&m.Active, &m.CanInvite, &m.CanRead)
	conn.Release()
	if errors.Is(err, pgx.ErrNoRows) {
		err = ErrForbidden
	}
	if err = obs.Observe(ctx, "membership", start, err); err != nil {
		if errors.Is(err, ErrForbidden) {
			return Membership{}, ErrForbidden
		}
		return Membership{}, sourceError(ctx, err)
	}
	return m, nil
}

func RecheckCreateTx(ctx context.Context, tx pgx.Tx, actor Actor) error {
	m, err := scanMembership(ctx, tx.QueryRow(ctx, lockMembershipSQL, actor.TenantID, actor.PrincipalID))
	if err != nil {
		return err
	}
	if !m.Allows(CreateInvitation) {
		return ErrForbidden
	}
	return nil
}

func scanMembership(ctx context.Context, row pgx.Row) (Membership, error) {
	var m Membership
	err := row.Scan(&m.Active, &m.CanInvite, &m.CanRead)
	if errors.Is(err, pgx.ErrNoRows) {
		return Membership{}, ErrForbidden
	}
	if err != nil {
		return Membership{}, sourceError(ctx, err)
	}
	return m, nil
}

func sourceError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	kind, _ := postgres.Classify(ctx, err)
	switch {
	case kind == postgres.Canceled:
		return context.Canceled
	case kind == postgres.Timeout, errors.Is(err, ErrDependencyTimeout):
		cause := err
		if errors.Is(ctx.Err(), context.DeadlineExceeded) && !errors.Is(err, context.DeadlineExceeded) {
			cause = errors.Join(err, context.DeadlineExceeded)
		}
		return sourceFailureError{sentinel: ErrSourceTimeout, cause: cause}
	default:
		return sourceFailureError{sentinel: ErrSourceUnavailable, cause: err}
	}
}
