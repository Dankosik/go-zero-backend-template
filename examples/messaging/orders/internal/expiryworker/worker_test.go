package expiryworker

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/riverqueue/river"

	"example.com/backend/examples/messaging/orders/internal/expiry"
	"example.com/backend/internal/platform/jobs"
)

type stubRow struct {
	scan func(...any) error
}

func (r stubRow) Scan(dest ...any) error {
	return r.scan(dest...)
}

type stubTx struct {
	pgx.Tx
	exec     func(context.Context, string, ...any) (pgconn.CommandTag, error)
	queryRow func(context.Context, string, ...any) pgx.Row
}

func (s *stubTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	return s.exec(ctx, sql, args...)
}

func (s *stubTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return s.queryRow(ctx, sql, args...)
}

func TestReasonErrorsImplementJobReason(t *testing.T) {
	for _, err := range []error{errFailure, errReconcile} {
		re, ok := err.(jobs.ReasonError) //nolint:errorlint // direct assertion matches jobs.directSafeReason contract
		if !ok || re.JobReason() == "" || re.JobReason() != err.Error() {
			t.Fatalf("error %v does not satisfy jobs.ReasonError cleanly", err)
		}
	}
}

func TestWorkerValidationAndNilGuards(t *testing.T) {
	var nilWorker *Worker
	zeroWorker := &Worker{}

	if err := nilWorker.ValidateWorker(); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("nil ValidateWorker = %v, want ErrRegistry", err)
	}
	if err := zeroWorker.ValidateWorker(); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("zero ValidateWorker = %v, want ErrRegistry", err)
	}
	if err := nilWorker.CheckPermissions(t.Context()); !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("nil CheckPermissions = %v, want ErrAccess", err)
	}
	if err := zeroWorker.CheckPermissions(t.Context()); !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("zero CheckPermissions = %v, want ErrAccess", err)
	}
	if err := zeroWorker.Work(t.Context(), &river.Job[expiry.DraftExpiryCheck]{}); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("zero Work = %v, want ErrRegistry", err)
	}
	if err := expire(t.Context(), nil, expiry.DraftExpiryCheck{TenantID: "t", DraftID: "d", Revision: 1}); !errors.Is(err, errFailure) {
		t.Fatalf("expire(nil tx) = %v, want errFailure", err)
	}
}

func TestExpireEarlyWakeupWithoutRiverClientFailsWithoutPanic(t *testing.T) {
	future := time.Now().UTC().Add(time.Hour)
	tx := &stubTx{
		exec: func(context.Context, string, ...any) (pgconn.CommandTag, error) {
			return pgconn.NewCommandTag("UPDATE 0"), nil
		},
		queryRow: func(context.Context, string, ...any) pgx.Row {
			return stubRow{scan: func(dest ...any) error {
				status, ok := dest[0].(*string)
				if !ok {
					return errors.New("unexpected status target")
				}
				rev, ok := dest[1].(*int64)
				if !ok {
					return errors.New("unexpected rev target")
				}
				deadline, ok := dest[2].(*time.Time)
				if !ok {
					return errors.New("unexpected deadline target")
				}
				*status = "draft"
				*rev = 2
				*deadline = future
				return nil
			}}
		},
	}
	err := expire(t.Context(), tx, expiry.DraftExpiryCheck{TenantID: "t", DraftID: "d", Revision: 2})
	if !errors.Is(err, expiry.ErrSchedule) {
		t.Fatalf("expire without river client in context = %v, want ErrSchedule", err)
	}
}

func TestStartupChecksAndContextLifecycle(t *testing.T) {
	t.Run("nil_register_rejected", func(t *testing.T) {
		if err := run(t.Context(), nil, nil); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("run(nil register) = %v, want ErrRegistry", err)
		}
	})

	t.Run("nil_pool_rejected", func(t *testing.T) {
		reg := func(river.Worker[expiry.DraftExpiryCheck]) *jobs.Registry { return jobs.NewRegistry() }
		if err := run(t.Context(), nil, reg); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("run(nil pool) = %v, want ErrRegistry", err)
		}
	})

	t.Run("cancels_startup_before_run_and_runs_both_checks", func(t *testing.T) {
		var startupErr func() error
		var startupDeadline time.Time
		var permChecked, workerChecked, ran bool
		err := runWith(t.Context(),
			func(ctx context.Context) error {
				dl, ok := ctx.Deadline()
				if !ok {
					t.Error("CheckPermissions did not receive bounded startup context")
				}
				startupDeadline = dl
				startupErr = ctx.Err
				permChecked = true
				return nil
			},
			func(ctx context.Context) error {
				dl, ok := ctx.Deadline()
				if !ok || !dl.Equal(startupDeadline) {
					t.Error("CheckWorkerAccess did not share startup context deadline")
				}
				workerChecked = true
				return nil
			},
			func(ctx context.Context) error {
				ran = true
				if startupErr == nil || startupErr() == nil {
					t.Error("startup context was not canceled before jobs.Run")
				}
				return ctx.Err()
			},
		)
		if err != nil || !permChecked || !workerChecked || !ran {
			t.Fatalf("runWith = %v (perm=%v worker=%v ran=%v)", err, permChecked, workerChecked, ran)
		}
	})

	t.Run("preserves_parent_cancellation_during_check", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		err := runWith(ctx,
			func(sctx context.Context) error {
				cancel()
				return sctx.Err()
			},
			func(context.Context) error {
				t.Error("CheckWorkerAccess ran after CheckPermissions failed")
				return nil
			},
			func(context.Context) error {
				t.Error("jobs.Run ran after cancellation")
				return nil
			},
		)
		if !errors.Is(err, context.Canceled) || errors.Is(err, jobs.ErrAccess) {
			t.Fatalf("canceled startup = %v, want context.Canceled (not ErrAccess)", err)
		}
	})

	t.Run("maps_worker_access_failure_to_err_access", func(t *testing.T) {
		err := runWith(t.Context(),
			func(context.Context) error { return nil },
			func(context.Context) error { return &pgconn.PgError{Code: pgerrcode.InsufficientPrivilege} },
			func(context.Context) error {
				t.Error("jobs.Run ran after CheckWorkerAccess failed")
				return nil
			},
		)
		if !errors.Is(err, jobs.ErrAccess) {
			t.Fatalf("failed worker access = %v, want ErrAccess", err)
		}
	})

	t.Run("database_failure_is_not_access_denied", func(t *testing.T) {
		missing := &pgconn.PgError{Code: pgerrcode.UndefinedTable}
		err := runWith(t.Context(), func(context.Context) error { return missing }, nil, nil)
		if !errors.Is(err, missing) || jobs.StartupReason(err) != "job_startup_failed" {
			t.Fatalf("missing table returned %v", err)
		}
	})

	t.Run("preserves_startup_deadline_exceeded", func(t *testing.T) {
		err := runWith(t.Context(),
			func(context.Context) error { return context.DeadlineExceeded },
			func(context.Context) error {
				t.Error("CheckWorkerAccess ran after timeout")
				return nil
			},
			func(context.Context) error {
				t.Error("jobs.Run ran after timeout")
				return nil
			},
		)
		if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, jobs.ErrAccess) {
			t.Fatalf("deadline startup = %v, want context.DeadlineExceeded", err)
		}
	})

	t.Run("preserves_startup_deadline_on_query_canceled_57014", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			err := runWith(t.Context(),
				func(sctx context.Context) error {
					<-sctx.Done()
					return &pgconn.PgError{Code: pgerrcode.QueryCanceled}
				},
				func(context.Context) error {
					t.Error("CheckWorkerAccess ran after startup deadline")
					return nil
				},
				func(context.Context) error {
					t.Error("jobs.Run ran after startup deadline")
					return nil
				},
			)
			if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, jobs.ErrAccess) {
				t.Fatalf("startup deadline 57014 = %v, want context.DeadlineExceeded", err)
			}
		})
	})
}
