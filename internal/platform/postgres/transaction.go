package postgres

import (
	"context"
	"errors"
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

func Write[T any](op context.Context, conn *pgxpool.Conn, commitReserve time.Duration,
	report func(context.Context, string, time.Time, error) error,
	save func(context.Context, pgx.Tx) (T, bool, error),
) (result T, err error) {
	if conn == nil {
		return result, ErrTarget
	}
	if report == nil {
		report = func(context.Context, string, time.Time, error) error { return nil }
	}
	work, stop := WorkContext(op, commitReserve)
	defer stop()
	var tx pgx.Tx
	phase, start := "begin", time.Now()
	defer func() {
		finish := time.Now()
		ctx := work
		if phase == "commit" || work.Err() == nil {
			ctx = context.WithoutCancel(op)
		}
		var cleanup error
		if tx != nil {
			cleanup = Rollback(op, tx)
		}
		conn.Release()
		if err != nil || phase == "commit" {
			if mapped := report(ctx, phase, start, err); err != nil && mapped != nil {
				err = mapped
			}
		}
		if tx != nil && !errors.Is(cleanup, pgx.ErrTxClosed) {
			_ = report(context.WithoutCancel(op), "rollback", finish, cleanup)
		}
	}()
	tx, err = conn.BeginTx(work, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return result, err
	}
	_ = report(work, phase, start, nil)
	phase, start = "write", time.Now()
	if _, err = tx.Exec(work, "SET LOCAL lock_timeout='650ms'; SET LOCAL statement_timeout='750ms'"); err != nil {
		return result, err
	}
	value, changed, err := save(work, tx)
	if err != nil {
		return result, err
	}
	_ = report(work, phase, start, nil)
	if !changed {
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
	return value, nil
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
	if pg, ok := errors.AsType[*pgconn.PgError](err); ok && (pg.Code == pgerrcode.SerializationFailure || pg.Code == pgerrcode.DeadlockDetected) {
		return commitError{outcome: ErrCommitAborted, cause: err}
	}
	return commitError{outcome: ErrCommitUnknown, cause: err}
}

func Rollback(parent context.Context, tx pgx.Tx) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(parent), 100*time.Millisecond)
	defer cancel()
	return tx.Rollback(cleanup)
}
