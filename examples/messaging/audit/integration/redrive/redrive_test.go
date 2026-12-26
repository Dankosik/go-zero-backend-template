//go:build integration

package redrive_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/messaging/audit/internal/consumer"
	"example.com/backend/examples/messaging/internal/drafted"
	v1 "example.com/backend/examples/messaging/internal/gen/events/orders/v1"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func provisionAudit(t *testing.T) (*pgtest.Cluster, *pgxpool.Pool) {
	t.Helper()
	cluster := pgtest.Start(t)
	cluster.Provision(t, "../../../audit", "audit", "worker")
	pool, err := pgxpool.New(t.Context(), cluster.DSN("audit_worker"))
	check(t, err)
	t.Cleanup(pool.Close)
	return cluster, pool
}

func newDelivery(t *testing.T, seq uint64, draftID string) inbox.Delivery {
	t.Helper()
	id := uuid.NewV7()
	msg, err := drafted.Encode(id.String(), time.Now(), &v1.OrderDrafted{
		DraftId: draftID, ProductId: uuid.New().String(), Quantity: new(int32(3)),
		AmountMinor: new(int64(500)), Currency: "USD", OfferRevision: new(int64(1)),
	})
	check(t, err)
	return inbox.Delivery{
		Message:         msg,
		Stream:          drafted.Destination,
		LogicalConsumer: "audit.order_drafted",
		Generation:      "g1",
		Sequence:        seq,
	}
}

func captureQuarantine(t *testing.T, pool *pgxpool.Pool, d inbox.Delivery, reason inbox.Reason) uuid.UUID {
	t.Helper()
	ctx := t.Context()
	check(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		return inbox.CaptureTx(ctx, tx, d, reason)
	}))
	var id uuid.UUID
	check(t, pool.QueryRow(ctx, `SELECT quarantine_id FROM app.inbox_quarantine
		WHERE logical_consumer=$1 AND stream_sequence=$2`, d.LogicalConsumer, d.Sequence).Scan(&id))
	return id
}

func verify(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	var ok bool
	check(t, pool.QueryRow(t.Context(), sql, args...).Scan(&ok))
	if !ok {
		t.Fatalf("assertion failed: %s", sql)
	}
}

func TestRedriveTx(t *testing.T) {
	_, pool := provisionAudit(t)
	ctx := t.Context()

	t.Run("applies_quarantined_event_atomically_and_blocks_repeat", func(t *testing.T) {
		draftID := uuid.New().String()
		d := newDelivery(t, 1, draftID)
		qID := captureQuarantine(t, pool, d, inbox.Exhausted)

		check(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			return inbox.RedriveTx(ctx, tx, qID, func(ctx context.Context, tx pgx.Tx, d inbox.Delivery) error {
				if err := consumer.Apply(ctx, tx, d); err != nil {
					return err
				}
				return consumer.Apply(ctx, tx, d)
			})
		}))
		verify(t, pool, `SELECT (SELECT resolution_state='resolved_redriven' FROM app.inbox_quarantine WHERE quarantine_id=$1)
			AND (SELECT count(*)=1 FROM app.inbox WHERE stream_sequence=1)
			AND (SELECT count(*)=1 FROM app.audit_entry WHERE draft_id=$2)`, qID, draftID)

		err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			return inbox.RedriveTx(ctx, tx, qID, consumer.Apply)
		})
		if !errors.Is(err, inbox.ErrQuarantineClosed) {
			t.Fatalf("repeat RedriveTx = %v, want ErrQuarantineClosed", err)
		}
	})

	t.Run("rollback_on_apply_error_leaves_row_investigating", func(t *testing.T) {
		d := newDelivery(t, 2, uuid.New().String())
		qID := captureQuarantine(t, pool, d, inbox.Exhausted)
		sentinel := errors.New("apply failed")

		err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			return inbox.RedriveTx(ctx, tx, qID, func(context.Context, pgx.Tx, inbox.Delivery) error {
				return sentinel
			})
		})
		if !errors.Is(err, sentinel) {
			t.Fatalf("RedriveTx apply failure = %v, want %v", err, sentinel)
		}
		verify(t, pool, `SELECT (SELECT resolution_state='investigating' FROM app.inbox_quarantine WHERE quarantine_id=$1)
			AND NOT EXISTS (SELECT FROM app.inbox WHERE stream_sequence=2)`, qID)
	})

	t.Run("custom_apply_without_ApplyTx_still_records_inbox_dedup_row", func(t *testing.T) {
		d := newDelivery(t, 3, uuid.New().String())
		qID := captureQuarantine(t, pool, d, inbox.Missing)
		called := 0

		check(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			return inbox.RedriveTx(ctx, tx, qID, func(_ context.Context, _ pgx.Tx, got inbox.Delivery) error {
				called++
				if got.Sequence != 3 || got.LogicalConsumer != d.LogicalConsumer {
					return errors.New("unexpected delivery")
				}
				return nil
			})
		}))
		if called != 1 {
			t.Fatalf("custom apply calls = %d, want 1", called)
		}
		verify(t, pool, `SELECT (SELECT resolution_state='resolved_redriven' FROM app.inbox_quarantine WHERE quarantine_id=$1)
			AND (SELECT count(*)=1 FROM app.inbox WHERE stream_sequence=3)`, qID)
	})

	t.Run("already_applied_event_converges_without_reapplying", func(t *testing.T) {
		draftID := uuid.New().String()
		d := newDelivery(t, 4, draftID)
		check(t, inbox.Process(ctx, pool, d, consumer.Apply))
		qID := captureQuarantine(t, pool, d, inbox.Exhausted)

		called := false
		check(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			return inbox.RedriveTx(ctx, tx, qID, func(context.Context, pgx.Tx, inbox.Delivery) error {
				called = true
				return nil
			})
		}))
		if called {
			t.Fatal("apply was invoked for an already-applied event")
		}
		verify(t, pool, `SELECT (SELECT resolution_state='resolved_redriven' FROM app.inbox_quarantine WHERE quarantine_id=$1)
			AND (SELECT count(*)=1 FROM app.audit_entry WHERE draft_id=$2)`, qID, draftID)
	})

	t.Run("custom_effect_waits_for_inflight_delivery", func(t *testing.T) {
		draftID := uuid.New().String()
		d := newDelivery(t, 8, draftID)
		qID := captureQuarantine(t, pool, d, inbox.Exhausted)
		winner, err := pool.Begin(ctx)
		check(t, err)
		var wg sync.WaitGroup
		defer func() {
			_ = postgres.Rollback(ctx, winner)
			wg.Wait()
		}()
		check(t, consumer.Apply(ctx, winner, d))
		called := false
		result := make(chan error, 1)
		wg.Go(func() {
			result <- inbox.Transact(ctx, pool, func(tx pgx.Tx) error {
				return inbox.RedriveTx(ctx, tx, qID, func(context.Context, pgx.Tx, inbox.Delivery) error {
					called = true
					return nil
				})
			})
		})
		observer, err := pool.Acquire(ctx)
		check(t, err)
		defer observer.Release()
		pgtest.AwaitSQL(t, observer.Conn(), 3*time.Second, 5*time.Millisecond,
			`SELECT EXISTS (SELECT FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid)))`, winner.Conn().PgConn().PID())
		check(t, winner.Commit(ctx))
		check(t, <-result)
		if called {
			t.Fatal("custom redrive repeated an in-flight delivery")
		}
		verify(t, pool, `SELECT (SELECT resolution_state='resolved_redriven' FROM app.inbox_quarantine WHERE quarantine_id=$1)
			AND (SELECT count(*)=1 FROM app.audit_entry WHERE draft_id=$2)`, qID, draftID)
	})

	t.Run("conflicting_inbox_row_refused_and_rolls_back", func(t *testing.T) {
		d1 := newDelivery(t, 5, uuid.New().String())
		check(t, inbox.Process(ctx, pool, d1, consumer.Apply))

		eventID := d1.Message.Header["ce-id"][0]
		conflictMsg, err := drafted.Encode(eventID, time.Now(), &v1.OrderDrafted{
			DraftId: uuid.New().String(), ProductId: uuid.New().String(), Quantity: new(int32(9)),
			AmountMinor: new(int64(900)), Currency: "USD", OfferRevision: new(int64(2)),
		})
		check(t, err)
		dConflict := inbox.Delivery{
			Message:         conflictMsg,
			Stream:          drafted.Destination,
			LogicalConsumer: "audit.order_drafted",
			Generation:      "g1",
			Sequence:        6,
		}
		qID := captureQuarantine(t, pool, dConflict, inbox.Conflict)

		err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			return inbox.RedriveTx(ctx, tx, qID, consumer.Apply)
		})
		if !errors.Is(err, inbox.ErrConflict) {
			t.Fatalf("conflicting RedriveTx = %v, want ErrConflict", err)
		}
		verify(t, pool, `SELECT resolution_state='investigating' FROM app.inbox_quarantine WHERE quarantine_id=$1`, qID)
	})

	t.Run("changed_identity_inside_redrive_rolls_back", func(t *testing.T) {
		d := newDelivery(t, 9, uuid.New().String())
		qID := captureQuarantine(t, pool, d, inbox.Exhausted)
		err := inbox.Transact(ctx, pool, func(tx pgx.Tx) error {
			return inbox.RedriveTx(ctx, tx, qID, func(ctx context.Context, tx pgx.Tx, got inbox.Delivery) error {
				got.Message.Header["ce-time"] = []string{"2024-01-02T03:04:05.123456Z"}
				return consumer.Apply(ctx, tx, got)
			})
		})
		if !errors.Is(err, inbox.ErrConflict) {
			t.Fatalf("changed event = %v, want ErrConflict", err)
		}
		verify(t, pool, `SELECT (SELECT resolution_state='investigating' FROM app.inbox_quarantine WHERE quarantine_id=$1)
			AND NOT EXISTS (SELECT FROM app.inbox WHERE stream_sequence=9)`, qID)
	})

	t.Run("missing_and_discarded_cases_rejected", func(t *testing.T) {
		err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			return inbox.RedriveTx(ctx, tx, uuid.NewV7(), consumer.Apply)
		})
		if !errors.Is(err, inbox.ErrQuarantineNotFound) {
			t.Fatalf("missing ID RedriveTx = %v, want ErrQuarantineNotFound", err)
		}

		d := newDelivery(t, 7, uuid.New().String())
		qID := captureQuarantine(t, pool, d, inbox.Invalid)
		_, err = pool.Exec(ctx, "UPDATE app.inbox_quarantine SET resolution_state='resolved_discarded' WHERE quarantine_id=$1", qID)
		check(t, err)
		err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			return inbox.RedriveTx(ctx, tx, qID, consumer.Apply)
		})
		if !errors.Is(err, inbox.ErrQuarantineClosed) {
			t.Fatalf("discarded case RedriveTx = %v, want ErrQuarantineClosed", err)
		}
	})
}
