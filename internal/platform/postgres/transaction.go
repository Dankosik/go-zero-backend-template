package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrCommitAborted = errors.New("postgres commit aborted")
	ErrCommitUnknown = errors.New("postgres commit outcome unknown")
)

type commitError struct {
	outcome error
	cause   error
}

func (e commitError) Error() string   { return e.outcome.Error() }
func (e commitError) Unwrap() []error { return []error{e.outcome, e.cause} }

func WorkContext(op context.Context, commitReserve time.Duration) (context.Context, context.CancelFunc) {
	deadline, ok := op.Deadline()
	if !ok || commitReserve <= 0 {
		return context.WithCancel(op)
	}
	return context.WithDeadline(op, deadline.Add(-commitReserve))
}

type writeConn interface {
	BeginTx(ctx context.Context, txOptions pgx.TxOptions) (pgx.Tx, error)
	Release()
}

type Operation struct {
	Observer
	AcquireTimeout       time.Duration
	SlowAcquireThreshold time.Duration
	CommitReserve        time.Duration
}

func (db Operation) Read[T any](ctx context.Context, phase string, query func(*pgx.Conn) (T, error)) (T, error) {
	var zero T
	conn, err := db.Acquire(ctx, db.AcquireTimeout, db.SlowAcquireThreshold)
	if err != nil {
		return zero, err
	}
	start := time.Now()
	value, err := func() (T, error) {
		defer conn.Release()
		if err := ctx.Err(); err != nil {
			phase = "before_" + phase
			return zero, err
		}
		return query(conn.Conn())
	}()
	if err := db.Observe(ctx, phase, start, err); err != nil {
		return zero, err
	}
	return value, nil
}

func (db Operation) Write[T any](op context.Context,
	lookup func(ctx context.Context, conn *pgx.Conn) (value T, found bool, err error),
	save func(ctx context.Context, tx pgx.Tx) (value T, shouldCommit bool, err error),
) (T, error) {
	var zero T
	work, stop := WorkContext(op, db.CommitReserve)
	defer stop()
	conn, err := db.Acquire(work, db.AcquireTimeout, db.SlowAcquireThreshold)
	if err != nil {
		return zero, err
	}
	if lookup != nil {
		defer conn.Release()
		start := time.Now()
		value, found, err := lookup(work, conn.Conn())
		if err != nil || found {
			conn.Release()
			phase := "replay"
			if !found {
				phase = "lookup"
			}
			if err := db.Observe(work, phase, start, err); err != nil {
				return zero, err
			}
			return value, nil
		}
	}
	return write(op, work, conn, connectionTimeouts(conn), db.Observer, save)
}

func connectionTimeouts(conn *pgxpool.Conn) writeTimeouts {
	wt, _ := conn.Conn().PgConn().CustomData()[writeTimeoutsKey].(writeTimeouts)
	return wt
}

func Write[T any](op context.Context, conn *pgxpool.Conn, commitReserve time.Duration,
	obs Observer,
	save func(ctx context.Context, tx pgx.Tx) (value T, shouldCommit bool, err error),
) (result T, err error) {
	if conn == nil {
		return result, ErrTarget
	}
	work, stop := WorkContext(op, commitReserve)
	defer stop()
	return write(op, work, conn, connectionTimeouts(conn), obs, save)
}

func write[T any](op, work context.Context, conn writeConn,
	wt writeTimeouts,
	obs Observer,
	save func(context.Context, pgx.Tx) (T, bool, error),
) (result T, err error) {
	var tx pgx.Tx
	var committed bool
	phase, start := "begin", time.Now()
	defer func() {
		phaseElapsed := time.Since(start)
		ctx := work
		if phase == "commit" || work.Err() == nil {
			ctx = context.WithoutCancel(op)
		}
		var cleanup error
		var rollbackElapsed time.Duration
		if tx != nil {
			rollbackStart := time.Now()
			cleanup = Rollback(op, tx)
			rollbackElapsed = time.Since(rollbackStart)
		}
		conn.Release()
		if err != nil || committed {
			if mapped := obs.report(ctx, phase, phaseElapsed, err); err != nil && mapped != nil {
				err = mapped
			}
		}
		if tx != nil && !errors.Is(cleanup, pgx.ErrTxClosed) {
			_ = obs.report(context.WithoutCancel(op), "rollback", rollbackElapsed, cleanup)
		}
	}()
	tx, err = conn.BeginTx(work, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return result, err
	}
	phase, start = "write", time.Now()
	if wt == (writeTimeouts{}) {
		wt = writeTimeouts{lockMillis: defaultWriteLockTimeoutMs, statementMillis: defaultWriteStatementMs}
	}
	setLocal := fmt.Sprintf("SET LOCAL lock_timeout='%s'; SET LOCAL statement_timeout='%s'",
		formatPGMillis(wt.lockMillis), formatPGMillis(wt.statementMillis))
	if _, err = tx.Exec(work, setLocal); err != nil {
		return result, err
	}
	value, shouldCommit, err := save(work, tx)
	if err != nil {
		return result, err
	}
	_ = obs.report(work, phase, time.Since(start), nil)
	if !shouldCommit {
		return value, nil
	}
	phase, start = "before_commit", time.Now()
	if err := work.Err(); err != nil {
		return result, err
	}
	phase, start = "commit", time.Now()
	if err := Commit(op, tx); err != nil {
		return result, err
	}
	committed = true
	return value, nil
}

func Transact(ctx context.Context, pool *pgxpool.Pool, work func(pgx.Tx) error) error {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer func() { _ = Rollback(ctx, tx) }()
	if err := work(tx); err != nil {
		return err
	}
	return Commit(ctx, tx)
}

func Commit(ctx context.Context, tx pgx.Tx) error {
	if err := ctx.Err(); err != nil {
		return commitError{outcome: ErrCommitAborted, cause: err}
	}
	err := tx.Commit(ctx)
	if err == nil {
		return nil
	}
	if errors.Is(err, pgx.ErrTxCommitRollback) || pgconn.SafeToRetry(err) {
		return commitError{outcome: ErrCommitAborted, cause: err}
	}
	if pg, ok := errors.AsType[*pgconn.PgError](err); ok && pg != nil && (pg.Code == pgerrcode.SerializationFailure || pg.Code == pgerrcode.DeadlockDetected) {
		return commitError{outcome: ErrCommitAborted, cause: err}
	}
	return commitError{outcome: ErrCommitUnknown, cause: err}
}

func Rollback(parent context.Context, tx pgx.Tx) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(parent), 100*time.Millisecond)
	defer cancel()
	return tx.Rollback(cleanup)
}
