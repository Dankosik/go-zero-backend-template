//go:build integration

package database_test

import (
	"bytes"
	"cmp"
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
	"github.com/riverqueue/river"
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

const (
	repairTestKind  = "repair_test_job_v1"
	repairTestQueue = "repair_test"
)

type jobSeed struct {
	kind        string
	queue       string
	state       string
	attempt     int
	maxAttempts int
	finalized   bool
	metadata    string
}

type repairEnv struct {
	c          *pgtest.Cluster
	admin      *pgx.Conn
	workerPool *pgxpool.Pool
	appPool    *pgxpool.Pool
	client     *river.Client[pgx.Tx]
}

func newRepairEnv(t *testing.T) *repairEnv {
	t.Helper()
	c := pgtest.Start(t)
	c.Provision(t, fixture+"/orders", "orders", "app,worker")
	admin := connect(t, c.AdminDSN("orders"))
	workerPool := openPool(t, c, "orders_worker")
	appPool := openPool(t, c, "orders_app")
	client, err := enqueue.NewInserter()
	check(t, err)
	return &repairEnv{
		c:          c,
		admin:      admin,
		workerPool: workerPool,
		appPool:    appPool,
		client:     client,
	}
}

func (e *repairEnv) insertJob(t *testing.T, ctx context.Context, seed jobSeed) int64 {
	t.Helper()
	var finalizedAt *time.Time
	if seed.finalized {
		finalizedAt = new(time.Now().UTC().Add(-time.Minute).Truncate(time.Microsecond))
	}
	kind := cmp.Or(seed.kind, repairTestKind)
	queue := cmp.Or(seed.queue, repairTestQueue)
	metadata := cmp.Or(seed.metadata, `{}`)
	var id int64
	check(t, e.admin.QueryRow(ctx, `INSERT INTO app.river_job
		(kind, queue, args, state, attempt, max_attempts, scheduled_at, finalized_at, metadata)
		VALUES ($1, $2, '{}'::jsonb, $3::app.river_job_state, $4, $5, now() - interval '1 minute', $6, $7::jsonb)
		RETURNING id`,
		kind, queue, seed.state, seed.attempt, seed.maxAttempts, finalizedAt, metadata).Scan(&id))
	return id
}

func readRiverJob(t *testing.T, ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, id int64,
) riverJobSnapshot {
	t.Helper()
	var snap riverJobSnapshot
	check(t, q.QueryRow(ctx, `SELECT state::text, attempt, max_attempts, finalized_at, scheduled_at, metadata
		FROM app.river_job WHERE id=$1`, id).
		Scan(&snap.state, &snap.attempt, &snap.maxAttempts, &snap.finalizedAt, &snap.scheduledAt, &snap.metadata))
	return snap
}

func (e *repairEnv) testValidTransitions(t *testing.T) {
	for _, tc := range []struct {
		name            string
		seed            jobSeed
		wantMaxAttempts int
	}{
		{
			name: "discarded_exhausted_bumps_max_attempts",
			seed: jobSeed{
				state:       "discarded",
				attempt:     2,
				maxAttempts: 2,
				finalized:   true,
				metadata:    `{"cancel_attempted_at":"2026-12-22T00:00:00Z","op_ref":"0123456789abcdef"}`,
			},
			wantMaxAttempts: 3,
		},
		{
			name: "cancelled_preserves_remaining_budget",
			seed: jobSeed{
				state:       "cancelled",
				attempt:     1,
				maxAttempts: 5,
				finalized:   true,
				metadata:    `{"op_ref":"fedcba9876543210"}`,
			},
			wantMaxAttempts: 5,
		},
		{
			name:            "retryable_becomes_available",
			seed:            jobSeed{state: "retryable", attempt: 1, maxAttempts: 4},
			wantMaxAttempts: 4,
		},
		{
			name:            "scheduled_becomes_available",
			seed:            jobSeed{state: "scheduled", attempt: 0, maxAttempts: 3},
			wantMaxAttempts: 3,
		},
		{
			name:            "pending_becomes_available",
			seed:            jobSeed{state: "pending", attempt: 0, maxAttempts: 3},
			wantMaxAttempts: 3,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			id := e.insertJob(t, ctx, tc.seed)
			tx, err := e.workerPool.Begin(ctx)
			check(t, err)
			defer func() { _ = postgres.Rollback(ctx, tx) }()

			retried, err := jobrepair.RetryTx(ctx, tx, e.client, jobrepair.Target{
				ID: id, Kind: repairTestKind, Queue: repairTestQueue, Attempt: tc.seed.attempt,
			})
			check(t, err)
			if retried.ID != id || retried.Kind != repairTestKind || retried.Queue != repairTestQueue ||
				retried.State != rivertype.JobStateAvailable || retried.Attempt != tc.seed.attempt ||
				retried.FinalizedAt != nil || retried.MaxAttempts != tc.wantMaxAttempts {
				t.Fatalf("unexpected retried row: %+v", retried)
			}
			check(t, tx.Commit(ctx))

			after := readRiverJob(t, ctx, e.admin, id)
			if after.state != "available" || after.attempt != tc.seed.attempt ||
				after.maxAttempts != tc.wantMaxAttempts || after.finalizedAt != nil {
				t.Fatalf("unexpected committed row: %+v", after)
			}
			if tc.seed.metadata != "" {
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
}

func (e *repairEnv) testMissingJob(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	tx, err := e.workerPool.Begin(ctx)
	check(t, err)
	defer func() { _ = postgres.Rollback(ctx, tx) }()

	got, err := jobrepair.RetryTx(ctx, tx, e.client, jobrepair.Target{
		ID: 999_999_999, Kind: repairTestKind, Queue: repairTestQueue, Attempt: 1,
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
}

func (e *repairEnv) testRunningJob(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	id := e.insertJob(t, ctx, jobSeed{state: "running", attempt: 2, maxAttempts: 5, metadata: `{"op_ref":"run1"}`})
	before := readRiverJob(t, ctx, e.admin, id)

	for _, tc := range []struct {
		name   string
		target jobrepair.Target
		want   error
	}{
		{
			name:   "same_attempt",
			target: jobrepair.Target{ID: id, Kind: repairTestKind, Queue: repairTestQueue, Attempt: 2},
			want:   jobrepair.ErrRunning,
		},
		{
			name:   "stale_attempt_on_running_reports_running",
			target: jobrepair.Target{ID: id, Kind: repairTestKind, Queue: repairTestQueue, Attempt: 1},
			want:   jobrepair.ErrRunning,
		},
		{
			name:   "wrong_kind_on_running_reports_mismatch",
			target: jobrepair.Target{ID: id, Kind: "other_kind", Queue: repairTestQueue, Attempt: 2},
			want:   jobrepair.ErrMismatch,
		},
		{
			name:   "wrong_queue_on_running_reports_mismatch",
			target: jobrepair.Target{ID: id, Kind: repairTestKind, Queue: "other_queue", Attempt: 2},
			want:   jobrepair.ErrMismatch,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			subCtx, subCancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer subCancel()
			tx, err := e.workerPool.Begin(subCtx)
			check(t, err)
			defer func() { _ = postgres.Rollback(subCtx, tx) }()

			got, err := jobrepair.RetryTx(subCtx, tx, e.client, tc.target)
			if !errors.Is(err, tc.want) || got != nil {
				t.Fatalf("running job (%s) = (%v, %v), want (nil, %v)", tc.name, got, err, tc.want)
			}
			check(t, tx.Commit(subCtx))

			after := readRiverJob(t, subCtx, e.admin, id)
			if after.state != before.state || after.attempt != before.attempt ||
				after.maxAttempts != before.maxAttempts || !after.scheduledAt.Equal(before.scheduledAt) {
				t.Fatalf("running job modified: before=%+v after=%+v", before, after)
			}
		})
	}
}

func (e *repairEnv) testFailedPostcondition(t *testing.T) {
	for _, tc := range []struct {
		name       string
		seed       jobSeed
		wantTarget jobrepair.Target
	}{
		{
			name:       "stale_attempt",
			seed:       jobSeed{state: "discarded", attempt: 2, maxAttempts: 2, finalized: true, metadata: `{"cancel_attempted_at":"2026-12-22T00:00:00Z"}`},
			wantTarget: jobrepair.Target{Kind: repairTestKind, Queue: repairTestQueue, Attempt: 1},
		},
		{
			name:       "mismatched_kind",
			seed:       jobSeed{kind: "foreign_kind_v1", state: "discarded", attempt: 1, maxAttempts: 1, finalized: true, metadata: `{"cancel_attempted_at":"2026-12-22T00:00:00Z"}`},
			wantTarget: jobrepair.Target{Kind: repairTestKind, Queue: repairTestQueue, Attempt: 1},
		},
		{
			name:       "mismatched_queue",
			seed:       jobSeed{queue: "foreign_queue", state: "discarded", attempt: 1, maxAttempts: 1, finalized: true, metadata: `{"cancel_attempted_at":"2026-12-22T00:00:00Z"}`},
			wantTarget: jobrepair.Target{Kind: repairTestKind, Queue: repairTestQueue, Attempt: 1},
		},
		{
			name:       "attempt_exceeds_max_attempts",
			seed:       jobSeed{state: "discarded", attempt: 3, maxAttempts: 2, finalized: true, metadata: `{"cancel_attempted_at":"2026-12-22T00:00:00Z"}`},
			wantTarget: jobrepair.Target{Kind: repairTestKind, Queue: repairTestQueue, Attempt: 3},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			id := e.insertJob(t, ctx, tc.seed)
			before := readRiverJob(t, ctx, e.admin, id)

			tx, err := e.workerPool.Begin(ctx)
			check(t, err)
			defer func() { _ = postgres.Rollback(ctx, tx) }()

			target := tc.wantTarget
			target.ID = id
			got, err := jobrepair.RetryTx(ctx, tx, e.client, target)
			if !errors.Is(err, jobrepair.ErrMismatch) || got != nil {
				t.Fatalf("%s = (%v, %v), want (nil, ErrMismatch)", tc.name, got, err)
			}

			inTx := readRiverJob(t, ctx, tx, id)
			if inTx.state != "discarded" || inTx.finalizedAt == nil || !inTx.finalizedAt.Equal(*before.finalizedAt) ||
				inTx.attempt != tc.seed.attempt || inTx.maxAttempts != tc.seed.maxAttempts ||
				!inTx.scheduledAt.Equal(before.scheduledAt) || !bytes.Equal(inTx.metadata, before.metadata) {
				t.Fatalf("%s mutated row inside tx: before=%+v inTx=%+v", tc.name, before, inTx)
			}

			check(t, tx.Commit(ctx))

			after := readRiverJob(t, ctx, e.admin, id)
			if after.state != "discarded" || after.finalizedAt == nil || !after.finalizedAt.Equal(*before.finalizedAt) ||
				after.attempt != tc.seed.attempt || after.maxAttempts != tc.seed.maxAttempts ||
				!after.scheduledAt.Equal(before.scheduledAt) || !bytes.Equal(after.metadata, before.metadata) {
				t.Fatalf("%s persisted invalid mutation after outer commit: before=%+v after=%+v", tc.name, before, after)
			}
		})
	}
}

func (e *repairEnv) testDatabaseErrors(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	id := e.insertJob(t, ctx, jobSeed{state: "discarded", attempt: 1, maxAttempts: 1, finalized: true})
	target := jobrepair.Target{ID: id, Kind: repairTestKind, Queue: repairTestQueue, Attempt: 1}

	t.Run("lock_timeout", func(t *testing.T) {
		subCtx, subCancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer subCancel()
		holder, err := e.admin.Begin(subCtx)
		check(t, err)
		defer func() { _ = postgres.Rollback(subCtx, holder) }()
		_, err = holder.Exec(subCtx, "SELECT id FROM app.river_job WHERE id=$1 FOR UPDATE", id)
		check(t, err)

		tx, err := e.workerPool.Begin(subCtx)
		check(t, err)
		defer func() { _ = postgres.Rollback(subCtx, tx) }()
		_, err = tx.Exec(subCtx, "SET LOCAL lock_timeout = '100ms'")
		check(t, err)

		_, err = jobrepair.RetryTx(subCtx, tx, e.client, target)
		if state(err) != pgerrcode.LockNotAvailable || errors.Is(err, jobrepair.ErrNotFound) || errors.Is(err, jobrepair.ErrMismatch) || errors.Is(err, jobrepair.ErrRunning) {
			t.Fatalf("lock timeout got %v (SQLSTATE %s), want 55P03", err, state(err))
		}
		var alive int
		check(t, tx.QueryRow(subCtx, "SELECT 1").Scan(&alive))
	})

	t.Run("insufficient_privilege", func(t *testing.T) {
		subCtx, subCancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer subCancel()
		tx, err := e.appPool.Begin(subCtx)
		check(t, err)
		defer func() { _ = postgres.Rollback(subCtx, tx) }()

		_, err = jobrepair.RetryTx(subCtx, tx, e.client, target)
		if state(err) != pgerrcode.InsufficientPrivilege || errors.Is(err, jobrepair.ErrNotFound) || errors.Is(err, jobrepair.ErrMismatch) {
			t.Fatalf("app role retry got %v (SQLSTATE %s), want 42501", err, state(err))
		}
	})
}

func (e *repairEnv) testSavepointReleaseFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	id := e.insertJob(t, ctx, jobSeed{state: "discarded", attempt: 1, maxAttempts: 1, finalized: true})
	opCtx, opCancel := context.WithCancel(ctx)
	defer opCancel()

	cfg := e.workerPool.Config()
	cfg.ConnConfig.Tracer = &sqlHookTracer{match: "release savepoint", onHit: opCancel}
	tracedPool, err := pgxpool.NewWithConfig(ctx, cfg)
	check(t, err)
	defer tracedPool.Close()

	tx, err := tracedPool.Begin(ctx)
	check(t, err)
	defer func() { _ = postgres.Rollback(ctx, tx) }()

	_, err = jobrepair.RetryTx(opCtx, tx, e.client, jobrepair.Target{
		ID: id, Kind: repairTestKind, Queue: repairTestQueue, Attempt: 1,
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("release savepoint cancel got %v, want context.Canceled", err)
	}
	if commitErr := tx.Commit(ctx); !errors.Is(commitErr, pgx.ErrTxClosed) {
		t.Fatalf("outer tx after release failure committed or returned %v, want pgx.ErrTxClosed", commitErr)
	}
	after := readRiverJob(t, ctx, e.admin, id)
	if after.state != "discarded" || after.maxAttempts != 1 || after.finalizedAt == nil {
		t.Fatalf("aborted release left row mutated: %+v", after)
	}
}

func (e *repairEnv) testSavepointRollbackFailure(t *testing.T) {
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
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			target := jobrepair.Target{ID: 999_999_998, Kind: repairTestKind, Queue: repairTestQueue, Attempt: 1}
			if !tc.missing {
				id := e.insertJob(t, ctx, jobSeed{state: "discarded", attempt: 3, maxAttempts: 2, finalized: true})
				target = jobrepair.Target{ID: id, Kind: repairTestKind, Queue: repairTestQueue, Attempt: 3}
			}

			gate := e.c.Gate(t, "orders_worker")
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
			defer func() { _ = postgres.Rollback(ctx, tx) }()

			opCtx, cancelOp := context.WithCancel(ctx)
			done := make(chan error, 1)
			var wg sync.WaitGroup
			wg.Go(func() {
				_, retryErr := jobrepair.RetryTx(opCtx, tx, e.client, target)
				done <- retryErr
			})
			defer func() {
				cancelOp()
				gate.Drop()
				wg.Wait()
			}()

			gate.Wait(t)
			gate.Drop()
			err = <-done
			wg.Wait()

			if err == nil || errors.Is(err, tc.forbiddenErr) {
				t.Fatalf("%s dropped savepoint rollback got %v, want non-%v failure", tc.name, err, tc.forbiddenErr)
			}
			if commitErr := tx.Commit(ctx); !errors.Is(commitErr, pgx.ErrTxClosed) {
				t.Fatalf("%s outer tx after failed savepoint rollback got %v, want pgx.ErrTxClosed", tc.name, commitErr)
			}
			if !tc.missing {
				after := readRiverJob(t, ctx, e.admin, target.ID)
				if after.state != "discarded" || after.maxAttempts != 2 || after.finalizedAt == nil {
					t.Fatalf("failed savepoint rollback persisted invalid mutation: %+v", after)
				}
			}
		})
	}
}

func TestRiverRepairRetryTx(t *testing.T) {
	env := newRepairEnv(t)
	t.Run("validTransitionsAndMetadataCleanup", env.testValidTransitions)
	t.Run("missingJob", env.testMissingJob)
	t.Run("runningJob", env.testRunningJob)
	t.Run("failedPostconditionRollsBackSavepointEvenIfOuterTxCommits", env.testFailedPostcondition)
	t.Run("databaseErrorsRemainDistinct", env.testDatabaseErrors)
	t.Run("savepointReleaseFailureAbortsOuterTx", env.testSavepointReleaseFailure)
	t.Run("savepointRollbackFailureAbortsOuterTx", env.testSavepointRollbackFailure)
}
