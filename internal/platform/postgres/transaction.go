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

// Write executes save inside a READ COMMITTED transaction on conn with pool-configured
// local lock and statement timeouts, reserving commitReserve from op's deadline for Commit.
//
// Write takes unconditional ownership of conn and always releases it before returning.
// When save returns changed == true and err == nil, Write commits the transaction;
// when save returns changed == false and err == nil (for example, an idempotent replay),
// Write rolls back the transaction cleanly and returns value.
func Write[T any](op context.Context, conn *pgxpool.Conn, commitReserve time.Duration,
	obs Observer,
	save func(ctx context.Context, tx pgx.Tx) (value T, changed bool, err error),
) (result T, err error) {
	if conn == nil {
		return result, ErrTarget
	}
	return write(op, conn, commitReserve, obs, save)
}

func write[T any](op context.Context, conn writeConn, commitReserve time.Duration,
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
	wt := lookupWriteTimeouts(obs.Pool)
	setLocal := fmt.Sprintf("SET LOCAL lock_timeout='%s'; SET LOCAL statement_timeout='%s'",
		formatPGMillis(wt.lockMillis), formatPGMillis(wt.statementMillis))
	if _, err = tx.Exec(work, setLocal); err != nil {
		return result, err
	}
	value, changed, err := save(work, tx)
	if err != nil {
		return result, err
	}
	_ = obs.report(work, phase, time.Since(start), nil)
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
	committed = true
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
