package svc

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"time"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/zeromicro/go-zero/core/logx"
)

var errQuery = errors.New("invitation query failed")

func classify(err error) (error, string) {
	switch {
	case err == nil:
		return nil, "none"
	case errors.Is(err, idempotency.ErrUnresolved):
		return idempotency.ErrUnresolved, "unresolved"
	case errors.Is(err, idempotency.ErrMismatch):
		return idempotency.ErrMismatch, "mismatch"
	case errors.Is(err, ErrReplayDenied):
		return ErrReplayDenied, "replay_denied"
	case errors.Is(err, ErrForbidden):
		return ErrForbidden, "denied"
	case errors.Is(err, ErrNotFound):
		return ErrNotFound, "not_found"
	case errors.Is(err, ErrSourceTimeout):
		return ErrSourceTimeout, "deadline"
	case errors.Is(err, ErrSourceUnavailable):
		return ErrSourceUnavailable, "source"
	case errors.Is(err, context.Canceled):
		return context.Canceled, "canceled"
	case errors.Is(err, context.DeadlineExceeded), pgconn.Timeout(err):
		return ErrDependencyTimeout, "deadline"
	case errors.Is(err, pgx.ErrNoRows):
		return ErrNotFound, "not_found"
	case errors.Is(err, postgres.ErrTarget):
		return postgres.ErrTarget, "target"
	case errors.Is(err, pgconn.ErrConnClosed), errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return ErrDependencyUnavailable, "connection"
	}
	if pg, ok := errors.AsType[*pgconn.PgError](err); ok {
		switch pg.Code {
		case "40001", "40P01", "42501", "42P01", "42703", "53300", "55P03", "57P01", "57P02", "57P03", "28P01", "28000", "3D000":
			return ErrDependencyUnavailable, pg.Code
		case "57014":
			return ErrDependencyTimeout, pg.Code
		case "23505":
			return errQuery, pg.Code
		}
	}
	if _, ok := errors.AsType[*tls.CertificateVerificationError](err); ok {
		return ErrDependencyUnavailable, "trust"
	}
	if _, ok := errors.AsType[*pgconn.ConnectError](err); ok {
		return ErrDependencyUnavailable, "connection"
	}
	if _, ok := errors.AsType[net.Error](err); ok {
		return ErrDependencyUnavailable, "connection"
	}
	return errQuery, "failed"
}

func commandResult(ctx context.Context, err error) (error, string) {
	result, cause := classify(err)
	if interrupted := ctx.Err(); interrupted != nil {
		result, cause = classify(interrupted)
		if errors.Is(interrupted, context.DeadlineExceeded) {
			result = errors.Join(result, interrupted)
		}
	}
	return result, cause
}

func (inv Invitations) classifyAndObserve(ctx context.Context, phase string, start time.Time, err error) error {
	result, cause := commandResult(ctx, err)
	inv.observe(ctx, phase, time.Since(start), result, cause)
	return result
}

func outcome(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, postgres.ErrCommitUnknown), errors.Is(err, idempotency.ErrUnresolved):
		return "outcome_unknown"
	case errors.Is(err, ErrForbidden):
		return "denied"
	case errors.Is(err, idempotency.ErrMismatch):
		return "mismatch"
	case errors.Is(err, postgres.ErrCommitAborted):
		return "aborted"
	case errors.Is(err, ErrNotFound):
		return "not_found"
	case errors.Is(err, ErrDependencyUnavailable), errors.Is(err, postgres.ErrTarget):
		return "unavailable"
	case errors.Is(err, ErrDependencyTimeout), errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	}
	return "failed"
}

func (inv Invitations) observe(ctx context.Context, phase string, elapsed time.Duration, result error, cause string) {
	stat := inv.DB.Stat()
	logx.WithContext(ctx).WithDuration(elapsed).Infow("invitations postgres",
		logx.Field("phase", phase), logx.Field("outcome", outcome(result)), logx.Field("cause", cause),
		logx.Field("acquired", stat.AcquiredConns()), logx.Field("idle", stat.IdleConns()),
		logx.Field("constructing", stat.ConstructingConns()), logx.Field("max", stat.MaxConns()),
		logx.Field("canceled_acquires", stat.CanceledAcquireCount()),
		logx.Field("empty_wait_ms", stat.EmptyAcquireWaitTime().Milliseconds()))
}
