//go:build integration

package database_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/jobs/enqueue"
	jobrepair "example.com/backend/internal/platform/jobs/repair"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
)

type sqlHookTracer struct {
	match string
	onHit func()
	once  sync.Once
}

func (h *sqlHookTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if h.onHit != nil && strings.Contains(strings.ToLower(data.SQL), h.match) {
		h.once.Do(h.onHit)
	}
	return ctx
}

func (*sqlHookTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

type riverJobSnapshot struct {
	state       string
	attempt     int
	maxAttempts int
	finalizedAt *time.Time
	scheduledAt time.Time
	metadata    []byte
}

func TestRiverRepairRetryTx(t *testing.T) {
	c := pgtest.Start(t)
	c.Provision(t, fixture+"/orders", "orders", "app,worker")

	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	admin := connect(t, c.AdminDSN("orders"))
	workerPool := openPool(t, c, "orders_worker")
	appPool := openPool(t, c, "orders_app")

	client, err := enqueue.NewInserter()
	check(t, err)

	const (
		wantKind  = "repair_test_job_v1"
		wantQueue = "repair_test"
	)

	insertJob := func(tb *testing.T, kind, queue, jobState string, attempt, maxAttempts int, finalized bool, metadata string) int64 {
		tb.Helper()
		var finalizedAt *time.Time
		if finalized {
			ts := time.Now().UTC().Add(-time.Minute).Truncate(time.Microsecond)
			finalizedAt = &ts
		}
		if metadata == "" {
			metadata = `{}`
		}
		var id int64
		check(tb, admin.QueryRow(ctx, `INSERT INTO app.river_job
			(kind, queue, args, state, attempt, max_attempts, scheduled_at, finalized_at, metadata)
			VALUES ($1, $2, '{}'::jsonb, $3::app.river_job_state, $4, $5, now() - interval '1 minute', $6, $7::jsonb)
			RETURNING id`,
			kind, queue, jobState, attempt, maxAttempts, finalizedAt, metadata).Scan(&id))
		return id
	}

	readJob := func(tb *testing.T, q interface {
		QueryRow(context.Context, string, ...any) pgx.Row
	}, id int64,
	) riverJobSnapshot {
		tb.Helper()
		var snap riverJobSnapshot
		check(tb, q.QueryRow(ctx, `SELECT state::text, attempt, max_attempts, finalized_at, scheduled_at, metadata
			FROM app.river_job WHERE id=$1`, id).
			Scan(&snap.state, &snap.attempt, &snap.maxAttempts, &snap.finalizedAt, &snap.scheduledAt, &snap.metadata))
		return snap
	}

	t.Run("validTransitionsAndMetadataCleanup", func(t *testing.T) {
		for _, tc := range []struct {
			name            string
			state           string
			attempt         int
			maxAttempts     int
			finalized       bool
			metadata        string
			wantMaxAttempts int
		}{
			{
				name:            "discarded_exhausted_bumps_max_attempts",
				state:           "discarded",
				attempt:         2,
				maxAttempts:     2,
				finalized:       true,
				metadata:        `{"cancel_attempted_at":"2026-12-22T00:00:00Z","op_ref":"0123456789abcdef"}`,
				wantMaxAttempts: 3,
			},
			{
				name:            "cancelled_preserves_remaining_budget",
				state:           "cancelled",
				attempt:         1,
				maxAttempts:     5,
				finalized:       true,
				metadata:        `{"op_ref":"fedcba9876543210"}`,
				wantMaxAttempts: 5,
			},
			{
				name:            "retryable_becomes_available",
				state:           "retryable",
				attempt:         1,
				maxAttempts:     4,
				finalized:       false,
				wantMaxAttempts: 4,
			},
			{
				name:            "scheduled_becomes_available",
				state:           "scheduled",
				attempt:         0,
				maxAttempts:     3,
				finalized:       false,
				wantMaxAttempts: 3,
			},
			{
				name:            "pending_becomes_available",
				state:           "pending",
				attempt:         0,
				maxAttempts:     3,
				finalized:       false,
				wantMaxAttempts: 3,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				id := insertJob(t, wantKind, wantQueue, tc.state, tc.attempt, tc.maxAttempts, tc.finalized, tc.metadata)
				tx, err := workerPool.Begin(ctx)
				check(t, err)
				defer func() { _ = tx.Rollback(ctx) }()

				retried, err := jobrepair.RetryTx(ctx, tx, client, jobrepair.Target{
					ID: id, Kind: wantKind, Queue: wantQueue, Attempt: tc.attempt,
				})
				check(t, err)
				if retried.ID != id || retried.Kind != wantKind || retried.Queue != wantQueue ||
					retried.State != rivertype.JobStateAvailable || retried.Attempt != tc.attempt ||
					retried.FinalizedAt != nil || retried.MaxAttempts != tc.wantMaxAttempts {
					t.Fatalf("unexpected retried row: %+v", retried)
				}
				check(t, tx.Commit(ctx))

				after := readJob(t, admin, id)
				if after.state != "available" || after.attempt != tc.attempt ||
					after.maxAttempts != tc.wantMaxAttempts || after.finalizedAt != nil {
					t.Fatalf("unexpected committed row: %+v", after)
				}
				if tc.metadata != "" {
					var meta map[string]any
					check(t, json.Unmarshal(after.metadata, &meta))
					if _, leaked := meta["cancel_attempted_at"]; leaked {
						t.Fatalf("cancel_attempted_at was not cleared: %s", after.metadata)
					}
					if _, keep := meta["op_ref"]; !keep {
						t.Fatalf("op_ref was dropped from metadata: %s", after.metadata)
					}
				}
			})
		}
	})

	t.Run("missingJob", func(t *testing.T) {
		tx, err := workerPool.Begin(ctx)
		check(t, err)
		defer func() { _ = tx.Rollback(ctx) }()

		got, err := jobrepair.RetryTx(ctx, tx, client, jobrepair.Target{
			ID: 999_999_999, Kind: wantKind, Queue: wantQueue, Attempt: 1,
		})
		if !errors.Is(err, jobrepair.ErrNotFound) || got != nil ||
			errors.Is(err, jobrepair.ErrRunning) || errors.Is(err, jobrepair.ErrMismatch) || errors.Is(err, jobrepair.ErrInvalid) {
			t.Fatalf("missing job = (%v, %v), want (nil, ErrNotFound)", got, err)
		}
		var alive int
		check(t, tx.QueryRow(ctx, "SELECT 1").Scan(&alive))
		if alive != 1 {
			t.Fatalf("outer tx unusable after ErrNotFound: %d", alive)
		}
	})

	t.Run("runningJob", func(t *testing.T) {
		id := insertJob(t, wantKind, wantQueue, "running", 2, 5, false, `{"op_ref":"run1"}`)
		before := readJob(t, admin, id)

		for _, tc := range []struct {
			name   string
			target jobrepair.Target
			want   error
		}{
			{
				name:   "same_attempt",
				target: jobrepair.Target{ID: id, Kind: wantKind, Queue: wantQueue, Attempt: 2},
				want:   jobrepair.ErrRunning,
			},
			{
				name:   "stale_attempt_on_running_reports_running",
				target: jobrepair.Target{ID: id, Kind: wantKind, Queue: wantQueue, Attempt: 1},
				want:   jobrepair.ErrRunning,
			},
			{
				name:   "wrong_kind_on_running_reports_mismatch",
				target: jobrepair.Target{ID: id, Kind: "other_kind", Queue: wantQueue, Attempt: 2},
				want:   jobrepair.ErrMismatch,
			},
			{
				name:   "wrong_queue_on_running_reports_mismatch",
				target: jobrepair.Target{ID: id, Kind: wantKind, Queue: "other_queue", Attempt: 2},
				want:   jobrepair.ErrMismatch,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				tx, err := workerPool.Begin(ctx)
				check(t, err)
				defer func() { _ = tx.Rollback(ctx) }()

				got, err := jobrepair.RetryTx(ctx, tx, client, tc.target)
				if !errors.Is(err, tc.want) || got != nil {
					t.Fatalf("running job (%s) = (%v, %v), want (nil, %v)", tc.name, got, err, tc.want)
				}
				check(t, tx.Commit(ctx))

				after := readJob(t, admin, id)
				if after.state != before.state || after.attempt != before.attempt ||
					after.maxAttempts != before.maxAttempts || !after.scheduledAt.Equal(before.scheduledAt) {
					t.Fatalf("running job modified: before=%+v after=%+v", before, after)
				}
			})
		}
	})

	t.Run("failedPostconditionRollsBackSavepointEvenIfOuterTxCommits", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			rowKind    string
			rowQueue   string
			rowAttempt int
			rowMax     int
			wantTarget jobrepair.Target
		}{
			{
				name:       "stale_attempt",
				rowKind:    wantKind,
				rowQueue:   wantQueue,
				rowAttempt: 2,
				rowMax:     2,
				wantTarget: jobrepair.Target{Kind: wantKind, Queue: wantQueue, Attempt: 1},
			},
			{
				name:       "mismatched_kind",
				rowKind:    "foreign_kind_v1",
				rowQueue:   wantQueue,
				rowAttempt: 1,
				rowMax:     1,
				wantTarget: jobrepair.Target{Kind: wantKind, Queue: wantQueue, Attempt: 1},
			},
			{
				name:       "mismatched_queue",
				rowKind:    wantKind,
				rowQueue:   "foreign_queue",
				rowAttempt: 1,
				rowMax:     1,
				wantTarget: jobrepair.Target{Kind: wantKind, Queue: wantQueue, Attempt: 1},
			},
			{
				name:       "attempt_exceeds_max_attempts",
				rowKind:    wantKind,
				rowQueue:   wantQueue,
				rowAttempt: 3,
				rowMax:     2,
				wantTarget: jobrepair.Target{Kind: wantKind, Queue: wantQueue, Attempt: 3},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				id := insertJob(t, tc.rowKind, tc.rowQueue, "discarded", tc.rowAttempt, tc.rowMax, true, `{"cancel_attempted_at":"2026-12-22T00:00:00Z"}`)
				before := readJob(t, admin, id)

				tx, err := workerPool.Begin(ctx)
				check(t, err)
				defer func() { _ = tx.Rollback(ctx) }()

				target := tc.wantTarget
				target.ID = id
				got, err := jobrepair.RetryTx(ctx, tx, client, target)
				if !errors.Is(err, jobrepair.ErrMismatch) || got != nil {
					t.Fatalf("%s = (%v, %v), want (nil, ErrMismatch)", tc.name, got, err)
				}

				inTx := readJob(t, tx, id)
				if inTx.state != "discarded" || inTx.finalizedAt == nil || !inTx.finalizedAt.Equal(*before.finalizedAt) ||
					inTx.attempt != tc.rowAttempt || inTx.maxAttempts != tc.rowMax ||
					!inTx.scheduledAt.Equal(before.scheduledAt) || !bytes.Equal(inTx.metadata, before.metadata) {
					t.Fatalf("%s mutated row inside tx: before=%+v inTx=%+v", tc.name, before, inTx)
				}

				check(t, tx.Commit(ctx))

				after := readJob(t, admin, id)
				if after.state != "discarded" || after.finalizedAt == nil || !after.finalizedAt.Equal(*before.finalizedAt) ||
					after.attempt != tc.rowAttempt || after.maxAttempts != tc.rowMax ||
					!after.scheduledAt.Equal(before.scheduledAt) || !bytes.Equal(after.metadata, before.metadata) {
					t.Fatalf("%s persisted invalid mutation after outer commit: before=%+v after=%+v", tc.name, before, after)
				}
			})
		}
	})

	t.Run("databaseErrorsRemainDistinct", func(t *testing.T) {
		id := insertJob(t, wantKind, wantQueue, "discarded", 1, 1, true, "")
		target := jobrepair.Target{ID: id, Kind: wantKind, Queue: wantQueue, Attempt: 1}

		t.Run("lock_timeout", func(t *testing.T) {
			holder, err := admin.Begin(ctx)
			check(t, err)
			defer func() { _ = holder.Rollback(ctx) }()
			_, err = holder.Exec(ctx, "SELECT id FROM app.river_job WHERE id=$1 FOR UPDATE", id)
			check(t, err)

			tx, err := workerPool.Begin(ctx)
			check(t, err)
			defer func() { _ = tx.Rollback(ctx) }()
			_, err = tx.Exec(ctx, "SET LOCAL lock_timeout = '100ms'")
			check(t, err)

			_, err = jobrepair.RetryTx(ctx, tx, client, target)
			if state(err) != pgerrcode.LockNotAvailable || errors.Is(err, jobrepair.ErrNotFound) || errors.Is(err, jobrepair.ErrMismatch) || errors.Is(err, jobrepair.ErrRunning) {
				t.Fatalf("lock timeout got %v (SQLSTATE %s), want 55P03", err, state(err))
			}
			var alive int
			check(t, tx.QueryRow(ctx, "SELECT 1").Scan(&alive))
		})

		t.Run("insufficient_privilege", func(t *testing.T) {
			tx, err := appPool.Begin(ctx)
			check(t, err)
			defer func() { _ = tx.Rollback(ctx) }()

			_, err = jobrepair.RetryTx(ctx, tx, client, target)
			if state(err) != pgerrcode.InsufficientPrivilege || errors.Is(err, jobrepair.ErrNotFound) || errors.Is(err, jobrepair.ErrMismatch) {
				t.Fatalf("app role retry got %v (SQLSTATE %s), want 42501", err, state(err))
			}
		})
	})

	t.Run("savepointReleaseFailureAbortsOuterTx", func(t *testing.T) {
		id := insertJob(t, wantKind, wantQueue, "discarded", 1, 1, true, "")
		opCtx, opCancel := context.WithCancel(ctx)
		defer opCancel()

		cfg := workerPool.Config()
		cfg.ConnConfig.Tracer = &sqlHookTracer{match: "release savepoint", onHit: opCancel}
		tracedPool, err := pgxpool.NewWithConfig(ctx, cfg)
		check(t, err)
		defer tracedPool.Close()

		tx, err := tracedPool.Begin(ctx)
		check(t, err)
		defer func() { _ = tx.Rollback(ctx) }()

		_, err = jobrepair.RetryTx(opCtx, tx, client, jobrepair.Target{
			ID: id, Kind: wantKind, Queue: wantQueue, Attempt: 1,
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("release savepoint cancel got %v, want context.Canceled", err)
		}
		if commitErr := tx.Commit(ctx); !errors.Is(commitErr, pgx.ErrTxClosed) {
			t.Fatalf("outer tx after release failure committed or returned %v, want pgx.ErrTxClosed", commitErr)
		}
		after := readJob(t, admin, id)
		if after.state != "discarded" || after.maxAttempts != 1 || after.finalizedAt == nil {
			t.Fatalf("aborted release left row mutated: %+v", after)
		}
	})

	t.Run("savepointRollbackFailureAbortsOuterTx", func(t *testing.T) {
		for _, tc := range []struct {
			name         string
			missing      bool
			forbiddenErr error
		}{
			{
				name:         "postcondition_violation",
				missing:      false,
				forbiddenErr: jobrepair.ErrMismatch,
			},
			{
				name:         "missing_job",
				missing:      true,
				forbiddenErr: jobrepair.ErrNotFound,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				target := jobrepair.Target{ID: 999_999_998, Kind: wantKind, Queue: wantQueue, Attempt: 1}
				if !tc.missing {
					id := insertJob(t, wantKind, wantQueue, "discarded", 3, 2, true, "")
					target = jobrepair.Target{ID: id, Kind: wantKind, Queue: wantQueue, Attempt: 3}
				}

				gate := c.Gate(t, "orders_worker")
				gatePool, err := postgres.NewWorkerPool(ctx, "orders", gate.Config)
				check(t, err)
				defer gatePool.Close()

				tracedCfg := gatePool.Config()
				tracedCfg.ConnConfig.Tracer = &sqlHookTracer{match: "rollback to savepoint", onHit: gate.Hold}
				tracedPool, err := pgxpool.NewWithConfig(ctx, tracedCfg)
				check(t, err)
				defer tracedPool.Close()

				tx, err := tracedPool.Begin(ctx)
				check(t, err)
				defer func() { _ = tx.Rollback(ctx) }()

				done := make(chan error, 1)
				go func() {
					_, retryErr := jobrepair.RetryTx(ctx, tx, client, target)
					done <- retryErr
				}()
				gate.Wait(t)
				gate.Drop()
				err = <-done

				if err == nil || errors.Is(err, tc.forbiddenErr) {
					t.Fatalf("%s dropped savepoint rollback got %v, want non-%v failure", tc.name, err, tc.forbiddenErr)
				}
				if commitErr := tx.Commit(ctx); !errors.Is(commitErr, pgx.ErrTxClosed) {
					t.Fatalf("%s outer tx after failed savepoint rollback got %v, want pgx.ErrTxClosed", tc.name, commitErr)
				}
				if !tc.missing {
					after := readJob(t, admin, target.ID)
					if after.state != "discarded" || after.maxAttempts != 2 || after.finalizedAt == nil {
						t.Fatalf("failed savepoint rollback persisted invalid mutation: %+v", after)
					}
				}
			})
		}
	})
}
