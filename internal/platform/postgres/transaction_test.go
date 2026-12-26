package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/internal/platform/postgres"
)

type unsentCommitError struct{ error }

func TestWorkContext(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		op, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		work, stop := postgres.WorkContext(op, 300*time.Millisecond)
		defer stop()
		<-work.Done()
		end, _ := op.Deadline()
		if op.Err() != nil || time.Until(end) != 300*time.Millisecond {
			t.Fatal("work did not leave the requested commit reserve")
		}
		short, release := postgres.WorkContext(op, 350*time.Millisecond)
		defer release()
		if !errors.Is(short.Err(), context.DeadlineExceeded) {
			t.Fatal("started more work inside the commit reserve")
		}
		unbounded, stopUnbounded := postgres.WorkContext(t.Context(), 300*time.Millisecond)
		defer stopUnbounded()
		if unbounded.Err() != nil {
			t.Fatalf("unbounded WorkContext expired immediately: %v", unbounded.Err())
		}
	})
	work, stop := postgres.WorkContext(t.Context(), 300*time.Millisecond)
	defer stop()
	if work.Err() != nil {
		t.Fatalf("deadline-less parent returned expired context: %v", work.Err())
	}
	if _, hasDeadline := work.Deadline(); hasDeadline {
		t.Fatal("deadline-less parent unexpectedly got a deadline")
	}
}

func (unsentCommitError) SafeToRetry() bool { return true }

type transaction struct {
	pgx.Tx
	commit   func(context.Context) error
	rollback func(context.Context) error
}

func (tx transaction) Commit(ctx context.Context) error   { return tx.commit(ctx) }
func (tx transaction) Rollback(ctx context.Context) error { return tx.rollback(ctx) }

func requireCommitResult(t *testing.T, got, outcome, cause error) {
	t.Helper()
	if !errors.Is(got, outcome) {
		t.Fatalf("Commit returned %v, want %v", got, outcome)
	}
	if !errors.Is(got, cause) {
		t.Fatalf("Commit lost cause %v", cause)
	}
	if errors.Is(got, postgres.ErrCommitAborted) && errors.Is(got, postgres.ErrCommitUnknown) {
		t.Fatal("commit matched both outcomes")
	}
}

func TestCommitOutcome(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name           string
		cause, outcome error
	}{
		{"success", nil, nil},
		{"unsent", unsentCommitError{io.ErrClosedPipe}, postgres.ErrCommitAborted},
		{"rollback", pgx.ErrTxCommitRollback, postgres.ErrCommitAborted},
		{"serialization", &pgconn.PgError{Code: "40001"}, postgres.ErrCommitAborted},
		{"deadlock", &pgconn.PgError{Code: "40P01"}, postgres.ErrCommitAborted},
		{"lost_reply", io.ErrUnexpectedEOF, postgres.ErrCommitUnknown},
		{"unknown_statement", &pgconn.PgError{Code: "40003"}, postgres.ErrCommitUnknown},
		{"unknown_transaction", &pgconn.PgError{Code: "08007"}, postgres.ErrCommitUnknown},
		{"unrecognized_constraint", &pgconn.PgError{Code: "23514"}, postgres.ErrCommitUnknown},
		{"typed_nil_pg_error", (*pgconn.PgError)(nil), postgres.ErrCommitUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			commits := 0
			tx := transaction{commit: func(context.Context) error {
				commits++
				return tc.cause
			}}
			err := postgres.Commit(t.Context(), tx)
			if commits != 1 {
				t.Fatalf("commit attempts = %d, want 1", commits)
			}
			requireCommitResult(t, err, tc.outcome, tc.cause)
		})
	}
}

func TestCommitDeadlineAfterDispatch(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		tx := transaction{commit: func(ctx context.Context) error {
			<-ctx.Done()
			return fmt.Errorf("waiting for commit reply: %w", ctx.Err())
		}}
		requireCommitResult(t, postgres.Commit(ctx, tx), postgres.ErrCommitUnknown, context.DeadlineExceeded)
	})
}

func TestCanceledCommitAndBoundedRollback(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		parent, cancel := context.WithCancel(t.Context())
		cancel()
		tx := transaction{
			commit: func(context.Context) error {
				t.Fatal("sent commit after cancellation")
				return nil
			},
			rollback: func(ctx context.Context) error {
				end, ok := ctx.Deadline()
				if !ok || ctx.Err() != nil || time.Until(end) != 100*time.Millisecond {
					t.Fatal("expected a fresh 100 ms rollback budget")
				}
				<-ctx.Done()
				return ctx.Err()
			},
		}
		primary := postgres.Commit(parent, tx)
		cleanup := postgres.Rollback(parent, tx)
		requireCommitResult(t, primary, postgres.ErrCommitAborted, context.Canceled)
		if !errors.Is(cleanup, context.DeadlineExceeded) {
			t.Fatalf("expected a separate rollback timeout, got %v", cleanup)
		}
		tx.rollback = func(context.Context) error { return pgx.ErrTxClosed }
		if err := postgres.Rollback(parent, tx); !errors.Is(err, pgx.ErrTxClosed) {
			t.Fatalf("rollback of a closed transaction returned %v", err)
		}
	})
}

func TestMissingPool(t *testing.T) {
	t.Run("transaction", func(t *testing.T) {
		err := postgres.Transact(t.Context(), nil, func(pgx.Tx) error {
			t.Fatal("transaction started without a pool")
			return nil
		})
		if !errors.Is(err, postgres.ErrTarget) {
			t.Fatalf("Transact = %v, want ErrTarget", err)
		}
	})
	t.Run("predicate", func(t *testing.T) {
		var observer postgres.Observer
		if err := observer.CheckPredicate(t.Context(), "ready", "SELECT true"); !errors.Is(err, postgres.ErrTarget) {
			t.Fatalf("CheckPredicate = %v, want ErrTarget", err)
		}
	})
}

func TestWriteRejectsNilConn(t *testing.T) {
	t.Parallel()
	val, err := postgres.Write(t.Context(), nil, 100*time.Millisecond, postgres.Observer{}, func(context.Context, pgx.Tx) (int, bool, error) {
		t.Fatal("save called with nil conn")
		return 1, true, nil
	})
	if val != 0 || !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("Write(nil conn) = (%d, %v), want (0, ErrTarget)", val, err)
	}
}
