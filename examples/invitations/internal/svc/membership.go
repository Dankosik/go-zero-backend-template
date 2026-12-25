package svc

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"log/slog"
	"net"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/correlation"
)

const membershipSQL = `SELECT active, can_invite, can_read_invitations
	FROM app.team_members WHERE team_id=$1 AND account_id=$2`

const lockMembershipSQL = membershipSQL + " FOR SHARE"

type sourceTimeoutError struct{}

func (sourceTimeoutError) Error() string { return "timeout" }
func (sourceTimeoutError) Timeout() bool { return true }

type sourceFailureError struct {
	sentinel error
	cause    error
}

func (e sourceFailureError) Error() string {
	return e.sentinel.Error()
}

func (e sourceFailureError) GoString() string {
	return e.sentinel.Error()
}

func (e sourceFailureError) LogValue() slog.Value {
	return slog.StringValue(e.sentinel.Error())
}

func (e sourceFailureError) Unwrap() []error {
	if e.cause == nil {
		return []error{e.sentinel}
	}
	return []error{e.sentinel, e.cause}
}

func scrubSourceCause(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, postgres.ErrAcquireTimeout):
		return postgres.ErrAcquireTimeout
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	case pgconn.Timeout(err):
		return sourceTimeoutError{}
	case errors.Is(err, postgres.ErrTarget):
		return postgres.ErrTarget
	case errors.Is(err, pgconn.ErrConnClosed):
		return pgconn.ErrConnClosed
	case errors.Is(err, io.EOF):
		return io.EOF
	case errors.Is(err, io.ErrUnexpectedEOF):
		return io.ErrUnexpectedEOF
	}
	if pg, ok := errors.AsType[*pgconn.PgError](err); ok && pg != nil && pg.Code != "" {
		return &pgconn.PgError{Code: pg.Code}
	}
	if _, ok := errors.AsType[*tls.CertificateVerificationError](err); ok {
		return &tls.CertificateVerificationError{}
	}
	if _, ok := errors.AsType[*pgconn.ConnectError](err); ok {
		return pgconn.ErrConnClosed
	}
	if _, ok := errors.AsType[net.Error](err); ok {
		return pgconn.ErrConnClosed
	}
	return nil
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
		cause := scrubSourceCause(err)
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			cause = context.DeadlineExceeded
		}
		return sourceFailureError{sentinel: ErrSourceTimeout, cause: cause}
	default:
		return sourceFailureError{sentinel: ErrSourceUnavailable, cause: scrubSourceCause(err)}
	}
}
