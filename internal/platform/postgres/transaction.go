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

// Write executes save inside a READ COMMITTED transaction on conn, reserving
// commitReserve from op's deadline for Commit. The local lock and statement
// timeouts follow the borrowed connection. Connections without configured write
// timeouts use platform defaults.
//
// Write takes unconditional ownership of conn and always releases it before returning.
// When save returns shouldCommit == true and err == nil, Write commits the transaction.
// When save returns shouldCommit == false and err == nil, as on an idempotent
// replay, Write attempts a bounded rollback and returns value. Rollback errors
// are reported separately through the observer.
func Write[T any](op context.Context, conn *pgxpool.Conn, commitReserve time.Duration,
	obs Observer,
	save func(ctx context.Context, tx pgx.Tx) (value T, shouldCommit bool, err error),
) (result T, err error) {
	if conn == nil {
		return result, ErrTarget
	}
	wt, _ := conn.Conn().PgConn().CustomData()[writeTimeoutsKey].(writeTimeouts)
	return write(op, conn, commitReserve, wt, obs, save)
}

func write[T any](op context.Context, conn writeConn, commitReserve time.Duration,
	wt writeTimeouts,
	obs Observer,
	save func(context.Context, pgx.Tx) (T, bool, error),
) (result T, err error) {
	work, stop := WorkContext(op, commitReserve)
	defer stop()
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

// Transact runs work in a transaction with the pool's default isolation level.
// It returns work's error unchanged or classifies the commit result with Commit.
// A bounded rollback releases an unfinished transaction even after cancellation.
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
