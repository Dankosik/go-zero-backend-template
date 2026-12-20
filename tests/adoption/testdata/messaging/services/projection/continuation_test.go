//go:build messaging

package projection_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/adoption/testdata/messaging/internal/drafted"
	v1 "example.com/backend/tests/adoption/testdata/messaging/internal/gen/events/orders/v1"
	"example.com/backend/tests/adoption/testdata/messaging/services/projection"
	"example.com/backend/tests/fixtures/pgtest"
)

const (
	logical = "projection.orders"
	entity  = "bb40eec4-828f-4f5b-bb8b-54dc53a0ccad"
	other   = "2d1f865a-0270-48b0-b43a-af81c8b7b9d1"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func message(t *testing.T, draft string, revision int64, quantity int32) event.Message {
	t.Helper()
	payload := &v1.OrderDrafted{
		DraftId: draft, ProductId: "81254c63-9f7d-46c1-8134-479092e76ebb", Quantity: proto.Int32(quantity),
		Currency: "USD", AmountMinor: proto.Int64(120 * int64(quantity)), OfferRevision: proto.Int64(8),
	}
	id, err := uuid.NewV7()
	check(t, err)
	var m event.Message
	if revision == 1 {
		m, err = drafted.Encode(id.String(), time.Now(), payload)
	} else {
		m, err = projection.Amended(id.String(), time.Now(), revision, payload)
	}
	check(t, err)
	return m
}

func db(t *testing.T) *pgtest.Cluster {
	t.Helper()
	cluster := pgtest.Start(t)
	cluster.Provision(t, "../..", "projection", "worker")
	return cluster
}

func worker(t *testing.T, cfg postgres.Config) (*pgxpool.Pool, *projection.Store) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(ctx, "projection", cfg)
	check(t, err)
	t.Cleanup(pool.Close)
	store, err := projection.New(pool)
	check(t, err)
	return pool, store
}

func inspect(t *testing.T, c *pgtest.Cluster, sql string, args ...any) {
	t.Helper()
	ctx := t.Context()
	conn, err := pgx.Connect(ctx, c.AdminDSN("projection"))
	check(t, err)
	defer conn.Close(ctx)
	var ok bool
	check(t, conn.QueryRow(ctx, sql, args...).Scan(&ok))
	if !ok {
		t.Fatalf("unexpected durable state for %s", sql)
	}
}

func TestProjectionRepairTie(t *testing.T) {
	ctx := t.Context()
	cluster := db(t)
	pool, store := worker(t, cluster.Config("projection_worker"))
	first := message(t, entity, 2, 2)
	second := message(t, other, 2, 2)
	if event.ExtractID(first) > event.ExtractID(second) {
		first, second = second, first
	}
	for i, m := range []event.Message{second, first, message(t, entity, 1, 1), message(t, other, 1, 1)} {
		d := inbox.Delivery{Message: m, LogicalConsumer: logical, Stream: "ORDERS", Generation: "test", Sequence: uint64(i + 1)}
		check(t, inbox.Process(ctx, pool, d, store.Apply))
	}
	admin, err := pgx.Connect(ctx, cluster.AdminDSN("projection"))
	check(t, err)
	defer admin.Close(ctx)
	_, err = admin.Exec(ctx, "UPDATE app.projection_changes SET received_at=now() WHERE status='pending'")
	check(t, err)
	repaired, err := store.Repair(ctx, logical)
	check(t, err)
	if !repaired {
		t.Fatal("neither ready successor was applied")
	}
	inspect(t, cluster, `SELECT (SELECT event_id=$1 FROM app.inbox WHERE ce_entityrevision=2)
		AND (SELECT event_id=$2 FROM app.pending_event)`, event.ExtractID(first), event.ExtractID(second))
}

func TestProjectionContinuation(t *testing.T) {
	ctx := t.Context()
	cluster := db(t)
	pool, store := worker(t, cluster.Config("projection_worker"))
	admin, err := pgx.Connect(ctx, cluster.AdminDSN("projection"))
	check(t, err)
	defer admin.Close(ctx)
	apply := func(m event.Message, seq uint64) error {
		d := inbox.Delivery{Message: m, LogicalConsumer: logical, Stream: "ORDERS", Generation: "test", Sequence: seq}
		return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error { return store.Apply(ctx, tx, d) })
	}
	first := message(t, entity, 1, 2)
	_, err = admin.Exec(ctx, "REVOKE USAGE ON SEQUENCE app.river_job_id_seq FROM projection_worker")
	check(t, err)
	err = apply(first, 1)
	if pgerr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgerr.Code != "42501" {
		t.Fatalf("wanted failed InsertTx, got %v", err)
	}
	inspect(t, cluster, `SELECT NOT EXISTS (SELECT FROM app.inbox)
		AND NOT EXISTS (SELECT FROM app.projection)
		AND NOT EXISTS (SELECT FROM app.projection_changes)
		AND NOT EXISTS (SELECT FROM app.river_job)`)
	_, err = admin.Exec(ctx, "GRANT USAGE ON SEQUENCE app.river_job_id_seq TO projection_worker")
	check(t, err)
	check(t, apply(first, 1))
	check(t, apply(first, 2))
	for _, m := range []event.Message{message(t, entity, 1, 3), message(t, entity, 2, 2)} {
		if err := apply(m, 3); !errors.Is(err, inbox.ErrConflict) {
			t.Fatalf("expected contradictory transition to fail, got %v", err)
		}
	}
	inspect(t, cluster, `SELECT (SELECT count(*) FROM app.inbox)=1
		AND (SELECT count(*) FROM app.projection_changes)=1
		AND (SELECT count(*) FROM app.river_job)=1
		AND (SELECT revision=1 AND quantity=2 FROM app.projection)`)

	d := inbox.Delivery{Message: first, LogicalConsumer: logical, Stream: "ORDERS", Generation: "test", Sequence: 1}
	for _, proof := range []struct {
		change string
		want   error
	}{
		{},
		{"DELETE FROM app.projection", inbox.ErrConflict},
		{"UPDATE app.river_job SET kind='other'", inbox.ErrConflict},
		{"UPDATE app.river_job SET queue='other'", inbox.ErrConflict},
		{"UPDATE app.river_job SET args='[]'::jsonb", inbox.ErrConflict},
		{"UPDATE app.river_job SET args=args || '{\"destination\":\"OTHER\"}'::jsonb", inbox.ErrConflict},
		{"DELETE FROM app.river_job", inbox.ErrUncertain},
	} {
		tx, err := admin.Begin(ctx)
		check(t, err)
		if proof.change != "" {
			_, err = tx.Exec(ctx, proof.change)
			check(t, err)
		}
		matched, err := store.Match(ctx, tx, d)
		check(t, tx.Rollback(ctx))
		if matched != (proof.want == nil) || !errors.Is(err, proof.want) {
			t.Fatalf("recovery proof after %q: matched=%v, error=%v, want %v", proof.change, matched, err, proof.want)
		}
	}

	third := message(t, entity, 3, 5)
	check(t, apply(third, 4))
	check(t, apply(third, 5))
	changed := message(t, other, 1, 4)
	for _, k := range []string{"ce-id", "Nats-Msg-Id"} {
		changed.Header[k] = third.Header[k]
	}
	if err := apply(changed, 6); !errors.Is(err, inbox.ErrConflict) {
		t.Fatalf("reused pending event ID: %v", err)
	}
	if repaired, err := store.Repair(ctx, logical); err != nil || repaired {
		t.Fatalf("missing predecessor: %v, %v", repaired, err)
	}
	check(t, apply(message(t, entity, 2, 5), 7))
	if repaired, err := store.Repair(ctx, "another.consumer"); err != nil || repaired {
		t.Fatalf("cross-consumer repair: %v, %v", repaired, err)
	}
	if repaired, err := store.Repair(ctx, logical); err != nil || !repaired {
		t.Fatalf("conflicting successor: %v, %v", repaired, err)
	}
	inspect(t, cluster, `SELECT (SELECT revision=2 AND quantity=5 FROM app.projection)
		AND NOT EXISTS (SELECT FROM app.pending_event)
		AND (SELECT count(*) FROM app.inbox)=2
		AND (SELECT count(*) FROM app.river_job)=2
		AND (SELECT stream_sequence=4 AND original_payload=$1 AND failure_code='conflict'
		     FROM app.inbox_quarantine)`, third.Data)
}
