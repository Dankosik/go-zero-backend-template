package postgres

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"log/slog"
	"net"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"example.com/backend/internal/platform/runtime/otelmetric"
)

const dbScopeName = "example.com/backend/internal/platform/postgres"

type Kind uint8

const (
	Other Kind = iota
	Unavailable
	Timeout
	Canceled
	Target
	UniqueViolation
)

const (
	CauseConnection = "connection"
	CauseTrust      = "trust"
)

func Classify(ctx context.Context, err error) (kind Kind, cause string) {
	if interrupted := ctx.Err(); err != nil && interrupted != nil {
		err = interrupted
	}
	kind, cause = classifyError(err)
	if _, ok := errors.AsType[poolAcquireError](err); ok {
		return Unavailable, cause
	}
	return kind, cause
}

func classifyError(err error) (Kind, string) {
	switch {
	case err == nil:
		return Other, "none"
	case errors.Is(err, context.Canceled):
		return Canceled, "canceled"
	case errors.Is(err, ErrAcquireTimeout):
		return Unavailable, "deadline"
	case errors.Is(err, context.DeadlineExceeded), pgconn.Timeout(err):
		return Timeout, "deadline"
	case errors.Is(err, ErrTarget):
		return Target, "target"
	case errors.Is(err, pgconn.ErrConnClosed), errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return Unavailable, CauseConnection
	}
	if pg, ok := errors.AsType[*pgconn.PgError](err); ok && pg != nil {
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
		return Unavailable, CauseTrust
	}
	if _, ok := errors.AsType[*pgconn.ConnectError](err); ok {
		return Unavailable, CauseConnection
	}
	if _, ok := errors.AsType[net.Error](err); ok {
		return Unavailable, CauseConnection
	}
	return Other, "failed"
}

type Result struct {
	Outcome string
	Cause   string
	Err     error
}

type Observer struct {
	Pool      *pgxpool.Pool
	Message   string
	MapError  func(ctx context.Context, err error) Result
	MapCommit func(err error) Result
}

func TechnicalOutcome(ctx context.Context, err error) (kind Kind, outcome, cause string) {
	if err == nil {
		return Other, "ok", "none"
	}
	if errors.Is(err, ErrCommitUnknown) {
		kind, cause = Classify(context.WithoutCancel(ctx), err)
		return kind, "outcome_unknown", cause
	}
	if errors.Is(err, ErrCommitAborted) {
		kind, cause = Classify(context.WithoutCancel(ctx), err)
		return kind, "aborted", cause
	}
	kind, cause = Classify(ctx, err)
	switch kind {
	case Canceled:
		return kind, "canceled", cause
	case Timeout:
		return kind, "timeout", cause
	case Unavailable, Target:
		return kind, "unavailable", cause
	default:
		return kind, "failed", cause
	}
}

func (o Observer) Acquire(ctx context.Context, maxWait, slowThreshold time.Duration) (*pgxpool.Conn, error) {
	start := time.Now()
	conn, err := acquire(ctx, o.Pool, maxWait)
	if err == nil {
		elapsed := time.Since(start)
		if slowThreshold <= 0 || elapsed >= slowThreshold {
			handedOff := false
			defer func() {
				if !handedOff {
					conn.Release()
				}
			}()
			o.emit(ctx, "acquire", elapsed, "ok", "none")
			handedOff = true
		}
		return conn, nil
	}
	return nil, o.Observe(ctx, "acquire", start, err)
}

func (o Observer) CheckPredicate(ctx context.Context, phase, query string) error {
	start := time.Now()
	err := CheckPredicate(ctx, o.Pool, query)
	return o.Observe(ctx, phase, start, err)
}

func (o Observer) Observe(ctx context.Context, phase string, start time.Time, err error) error {
	return o.observe(ctx, phase, time.Since(start), err)
}

func (o Observer) observe(ctx context.Context, phase string, elapsed time.Duration, err error) error {
	res := o.classify(ctx, err)
	o.emit(ctx, phase, elapsed, res.Outcome, res.Cause)
	return res.Err
}

func (o Observer) report(ctx context.Context, phase string, elapsed time.Duration, err error) error {
	switch phase {
	case "commit":
		if err != nil && o.MapCommit != nil {
			res := o.MapCommit(err)
			o.emit(ctx, phase, elapsed, res.Outcome, res.Cause)
			return res.Err
		}
		_, outcome, cause := TechnicalOutcome(ctx, err)
		o.emit(ctx, phase, elapsed, outcome, cause)
		return err
	case "rollback":
		_, outcome, cause := TechnicalOutcome(ctx, err)
		o.emit(ctx, phase, elapsed, outcome, cause)
		return err
	default:
		if err != nil {
			return o.observe(ctx, phase, elapsed, err)
		}
		if phase == "write" {
			o.emit(ctx, phase, elapsed, "ok", "none")
		}
		return nil
	}
}

func (o Observer) classify(ctx context.Context, err error) Result {
	if err == nil {
		return Result{Outcome: "ok", Cause: "none"}
	}
	if o.MapError != nil {
		return o.MapError(ctx, err)
	}
	_, outcome, cause := TechnicalOutcome(ctx, err)
	return Result{Outcome: outcome, Cause: cause, Err: err}
}

type operationMetrics struct {
	operations metric.Int64Counter
	duration   metric.Float64Histogram
	commits    metric.Int64Counter
}

var dbMetrics = otelmetric.Bind(dbScopeName, func(meter metric.Meter) (operationMetrics, error) {
	operations, opsErr := meter.Int64Counter("db_operations_total")
	duration, durationErr := meter.Float64Histogram("db_operation_duration_seconds",
		metric.WithExplicitBucketBoundaries(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5))
	commits, commitErr := meter.Int64Counter("db_commit_outcomes_total")
	return operationMetrics{operations, duration, commits}, errors.Join(opsErr, durationErr, commitErr)
})

func (o Observer) emit(ctx context.Context, phase string, elapsed time.Duration, outcome, cause string) {
	if o.Pool == nil || o.Message == "" {
		return
	}
	stat := o.Pool.Stat()
	metrics, _ := dbMetrics()
	attrs := metric.WithAttributeSet(attribute.NewSet(
		attribute.String("db.phase", phase),
		attribute.String("db.outcome", outcome),
		attribute.String("db.cause", cause),
	))
	metrics.operations.Add(ctx, 1, attrs)
	metrics.duration.Record(ctx, elapsed.Seconds(), attrs)
	if phase == "commit" {
		metrics.commits.Add(ctx, 1, metric.WithAttributes(attribute.String("db.outcome", outcome)))
	}
	slog.LogAttrs(ctx, slog.LevelInfo, o.Message,
		slog.String("phase", phase),
		slog.String("outcome", outcome),
		slog.String("cause", cause),
		slog.Duration("duration", elapsed),
		slog.Int("acquired", int(stat.AcquiredConns())),
		slog.Int("idle", int(stat.IdleConns())),
		slog.Int("constructing", int(stat.ConstructingConns())),
		slog.Int("max", int(stat.MaxConns())),
		slog.Int64("canceled_acquires", stat.CanceledAcquireCount()),
		slog.Int64("empty_wait_ms", stat.EmptyAcquireWaitTime().Milliseconds()),
	)
}

func ObservePool(pool *pgxpool.Pool, role string) (unregister func()) {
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
