package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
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
	deadline, _ := op.Deadline()
	return context.WithDeadline(op, deadline.Add(-commitReserve))
}

func Commit(ctx context.Context, tx pgx.Tx) error {
	if err := ctx.Err(); err != nil {
		return commitError{ErrCommitAborted, err}
	}
	err := tx.Commit(ctx)
	if err == nil {
		return nil
	}
	if errors.Is(err, pgx.ErrTxCommitRollback) || pgconn.SafeToRetry(err) {
		return commitError{ErrCommitAborted, err}
	}
	if pg, ok := errors.AsType[*pgconn.PgError](err); ok && (pg.Code == "40001" || pg.Code == "40P01") {
		return commitError{ErrCommitAborted, err}
	}
	return commitError{ErrCommitUnknown, err}
}

func Rollback(parent context.Context, tx pgx.Tx) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(parent), 100*time.Millisecond)
	defer cancel()
	return tx.Rollback(cleanup)
}
