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

// Operation runs short requests on the observer's pool. The caller supplies
// the operation deadline. AcquireTimeout must be positive. A zero
// SlowAcquireThreshold observes every checkout. CommitReserve only applies
// to writes and leaves the full deadline for Commit.
type Operation struct {
	Observer
	AcquireTimeout       time.Duration
	SlowAcquireThreshold time.Duration
	CommitReserve        time.Duration
}

// Read runs query without a transaction and releases the connection before
// reporting the phase. Finish scanning all rows before returning from query.
// On failure it returns the zero value and the observer's mapped error.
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

// Write checks out one connection for the entire operation. An optional
// lookup can replay a result without opening a transaction. A hit returns
// immediately. A lookup error stops the operation and is reported as "replay"
// if found is true or "lookup" otherwise. Only a miss without error or a nil
// lookup proceeds to save, which must recheck mutable preconditions in its
// READ COMMITTED transaction.
// When save succeeds, Write commits if shouldCommit is true. Otherwise it attempts
// a bounded rollback and returns the value even if rollback fails. The observer
// receives rollback errors separately, except pgx.ErrTxClosed. A save error prevents
// a commit regardless of shouldCommit. Write returns the zero value on error.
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
