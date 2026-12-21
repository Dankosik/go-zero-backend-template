package postgres

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/core/logx"
)

type Kind uint8

const (
	Other Kind = iota
	Unavailable
	Timeout
	Canceled
	Target
	UniqueViolation
)

func Classify(ctx context.Context, err error) (Kind, string) {
	if interrupted := ctx.Err(); interrupted != nil {
		err = interrupted
	}
	switch {
	case err == nil:
		return Other, "none"
	case errors.Is(err, context.Canceled):
		return Canceled, "canceled"
	case errors.Is(err, context.DeadlineExceeded), pgconn.Timeout(err):
		return Timeout, "deadline"
	case errors.Is(err, ErrTarget):
		return Target, "target"
	case errors.Is(err, pgconn.ErrConnClosed), errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return Unavailable, "connection"
	}
	if pg, ok := errors.AsType[*pgconn.PgError](err); ok {
		switch pg.Code {
		case "40001", "40P01", "42501", "42P01", "42703", "53300", "55P03", "57P01", "57P02", "57P03", "28P01", "28000", "3D000":
			return Unavailable, pg.Code
		case "57014":
			return Timeout, pg.Code
		case "23505":
			return UniqueViolation, pg.Code
		}
	}
	if _, ok := errors.AsType[*tls.CertificateVerificationError](err); ok {
		return Unavailable, "trust"
	}
	if _, ok := errors.AsType[*pgconn.ConnectError](err); ok {
		return Unavailable, "connection"
	}
	if _, ok := errors.AsType[net.Error](err); ok {
		return Unavailable, "connection"
	}
	return Other, "failed"
}

func Observe(ctx context.Context, pool *pgxpool.Pool, message, phase string, elapsed time.Duration, outcome, cause string) {
	stat := pool.Stat()
	logx.WithContext(ctx).WithDuration(elapsed).Infow(message,
		logx.Field("phase", phase), logx.Field("outcome", outcome), logx.Field("cause", cause),
		logx.Field("acquired", stat.AcquiredConns()), logx.Field("idle", stat.IdleConns()),
		logx.Field("constructing", stat.ConstructingConns()), logx.Field("max", stat.MaxConns()),
		logx.Field("canceled_acquires", stat.CanceledAcquireCount()),
		logx.Field("empty_wait_ms", stat.EmptyAcquireWaitTime().Milliseconds()))
}
