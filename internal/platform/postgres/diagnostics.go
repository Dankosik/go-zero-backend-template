package postgres

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/core/logx"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const dbScopeName = "example.com/backend/internal/platform/postgres"

type dbMetrics struct {
	provider      metric.MeterProvider
	operations    metric.Int64Counter
	duration      metric.Float64Histogram
	commitOutcome metric.Int64Counter
}

var cachedDBMetrics atomic.Pointer[dbMetrics]

func dbInstruments() *dbMetrics {
	mp := otel.GetMeterProvider()
	if cur := cachedDBMetrics.Load(); cur != nil && cur.provider == mp {
		return cur
	}
	meter := mp.Meter(dbScopeName)
	operations, _ := meter.Int64Counter("db_operations_total")
	duration, _ := meter.Float64Histogram("db_operation_duration_seconds",
		metric.WithExplicitBucketBoundaries(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5))
	commitOutcome, _ := meter.Int64Counter("db_commit_outcomes_total")
	next := &dbMetrics{
		provider:      mp,
		operations:    operations,
		duration:      duration,
		commitOutcome: commitOutcome,
	}
	cachedDBMetrics.Store(next)
	return next
}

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
		case pgerrcode.SerializationFailure, pgerrcode.DeadlockDetected,
			pgerrcode.InsufficientPrivilege, pgerrcode.UndefinedTable, pgerrcode.UndefinedColumn,
			pgerrcode.TooManyConnections, pgerrcode.LockNotAvailable,
			pgerrcode.AdminShutdown, pgerrcode.CrashShutdown, pgerrcode.CannotConnectNow,
			pgerrcode.InvalidPassword, pgerrcode.InvalidAuthorizationSpecification, pgerrcode.InvalidCatalogName:
			return Unavailable, pg.Code
		case pgerrcode.QueryCanceled:
			return Timeout, pg.Code
		case pgerrcode.UniqueViolation:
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
	m := dbInstruments()
	attrs := []attribute.KeyValue{
		attribute.String("db.phase", phase),
		attribute.String("db.outcome", outcome),
		attribute.String("db.cause", cause),
	}
	m.operations.Add(ctx, 1, metric.WithAttributes(attrs...))
	m.duration.Record(ctx, elapsed.Seconds(), metric.WithAttributes(attrs...))
	if phase == "commit" {
		m.commitOutcome.Add(ctx, 1, metric.WithAttributes(attribute.String("db.outcome", outcome)))
	}
	logx.WithContext(ctx).WithDuration(elapsed).Infow(message,
		logx.Field("phase", phase), logx.Field("outcome", outcome), logx.Field("cause", cause),
		logx.Field("acquired", stat.AcquiredConns()), logx.Field("idle", stat.IdleConns()),
		logx.Field("constructing", stat.ConstructingConns()), logx.Field("max", stat.MaxConns()),
		logx.Field("canceled_acquires", stat.CanceledAcquireCount()),
		logx.Field("empty_wait_ms", stat.EmptyAcquireWaitTime().Milliseconds()))
}

func ObservePool(pool *pgxpool.Pool, role string) func() {
	if pool == nil || role == "" {
		return func() {}
	}
	meter := otel.GetMeterProvider().Meter(dbScopeName)
	conns, err := meter.Int64ObservableGauge("db_pool_connections")
	if err != nil {
		return func() {}
	}
	canceled, err := meter.Int64ObservableCounter("db_pool_acquire_canceled_total")
	if err != nil {
		return func() {}
	}
	emptyWait, err := meter.Float64ObservableCounter("db_pool_empty_wait_seconds_total")
	if err != nil {
		return func() {}
	}
	roleAttr := attribute.String("db.pool.role", role)
	reg, err := meter.RegisterCallback(func(_ context.Context, obs metric.Observer) error {
		stat := pool.Stat()
		obs.ObserveInt64(conns, int64(stat.AcquiredConns()), metric.WithAttributes(roleAttr, attribute.String("state", "acquired")))
		obs.ObserveInt64(conns, int64(stat.IdleConns()), metric.WithAttributes(roleAttr, attribute.String("state", "idle")))
		obs.ObserveInt64(conns, int64(stat.ConstructingConns()), metric.WithAttributes(roleAttr, attribute.String("state", "constructing")))
		obs.ObserveInt64(conns, int64(stat.MaxConns()), metric.WithAttributes(roleAttr, attribute.String("state", "max")))
		obs.ObserveInt64(canceled, stat.CanceledAcquireCount(), metric.WithAttributes(roleAttr))
		obs.ObserveFloat64(emptyWait, stat.EmptyAcquireWaitTime().Seconds(), metric.WithAttributes(roleAttr))
		return nil
	}, conns, canceled, emptyWait)
	if err != nil {
		return func() {}
	}
	return func() { _ = reg.Unregister() }
}
