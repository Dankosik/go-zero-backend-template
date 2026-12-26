//go:build integration

package projection_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/examples/messaging/internal/drafted"
	v1 "example.com/backend/examples/messaging/internal/gen/events/orders/v1"
	"example.com/backend/examples/messaging/projection"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/platform/postgres"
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

func cleanupContext(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	return context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
}

func connectAdmin(t *testing.T, c *pgtest.Cluster) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(t.Context(), c.AdminDSN("projection"))
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		_ = conn.Close(cleanCtx)
	})
	return conn
}

func message(t *testing.T, draft string, revision int64, quantity int32) event.Message {
	t.Helper()
	return messageWithProduct(t, draft, "81254c63-9f7d-46c1-8134-479092e76ebb", revision, quantity)
}

func messageWithProduct(t *testing.T, draft, product string, revision int64, quantity int32) event.Message {
	t.Helper()
	payload := &v1.OrderDrafted{
		DraftId: draft, ProductId: product, Quantity: new(quantity),
		Currency: "USD", AmountMinor: new(120 * int64(quantity)), OfferRevision: new(int64(8)),
	}
	id := uuid.NewV7()
	var (
		m   event.Message
		err error
	)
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
	cluster.Provision(t, "..", "projection", "worker")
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
	defer func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		_ = conn.Close(cleanCtx)
	}()
	var ok bool
	check(t, conn.QueryRow(ctx, sql, args...).Scan(&ok))
	if !ok {
		t.Fatalf("unexpected durable state for %s", sql)
	}
}

func newRefusingRelayWorker(t *testing.T, store *projection.Store) *relay.Worker {
	t.Helper()
	return &relay.Worker{
		Authorize: store.Authorize,
		Publish: func(context.Context, string, *nats.Msg) (*js.PubAck, error) {
			t.Fatal("unauthorized publication reached publisher")
			return nil, nil
		},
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
	admin := connectAdmin(t, cluster)
	_, err := admin.Exec(ctx, "UPDATE app.projection_changes SET received_at=now() WHERE status='pending'")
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
	admin := connectAdmin(t, cluster)
	apply := func(m event.Message, seq uint64) error {
		d := inbox.Delivery{Message: m, LogicalConsumer: logical, Stream: "ORDERS", Generation: "test", Sequence: seq}
		return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error { return store.Apply(ctx, tx, d) })
	}
	first := message(t, entity, 1, 2)
	_, err := admin.Exec(ctx, "REVOKE USAGE ON SEQUENCE app.river_job_id_seq FROM projection_worker")
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		_, _ = admin.Exec(cleanCtx, "GRANT USAGE ON SEQUENCE app.river_job_id_seq TO projection_worker")
	})
	err = apply(first, 1)
	if pgerr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgerr.Code != pgerrcode.InsufficientPrivilege {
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
			if _, err = tx.Exec(ctx, proof.change); err != nil {
				_ = postgres.Rollback(ctx, tx)
				t.Fatal(err)
			}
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
	check(t, apply(first, 8))
	if err := apply(message(t, entity, 1, 3), 9); !errors.Is(err, inbox.ErrConflict) {
		t.Fatalf("different event for an older revision: %v", err)
	}
	inspect(t, cluster, `SELECT (SELECT revision=2 AND quantity=5 FROM app.projection)
		AND (SELECT stream_sequence=1 FROM app.inbox WHERE event_id=$2)
		AND NOT EXISTS (SELECT FROM app.pending_event)
		AND (SELECT count(*) FROM app.inbox)=2
		AND (SELECT count(*) FROM app.river_job)=2
		AND (SELECT stream_sequence=4 AND original_payload=$1 AND failure_code='conflict'
		     FROM app.inbox_quarantine)`, third.Data, event.ExtractID(first))
}

func TestProjectionAuthorizeRejectsUnauthorized(t *testing.T) {
	ctx := t.Context()
	cluster := db(t)
	pool, store := worker(t, cluster.Config("projection_worker"))
	admin := connectAdmin(t, cluster)

	first := message(t, entity, 1, 2)
	d := inbox.Delivery{Message: first, LogicalConsumer: logical, Stream: "ORDERS", Generation: "test", Sequence: 1}
	check(t, inbox.Process(ctx, pool, d, store.Apply))

	var jobID int64
	var rawArgs []byte
	check(t, admin.QueryRow(ctx, `SELECT id, args FROM app.river_job WHERE queue=$1`, outbox.Queue).Scan(&jobID, &rawArgs))
	var validPub outbox.PublishEventV1
	check(t, json.Unmarshal(rawArgs, &validPub))
	check(t, store.Authorize(ctx, jobID, validPub))

	appliedBinding := event.Binding{
		Subject: "projection.applied.v1",
		Source:  "urn:example:projection",
		Type:    "example.projection.applied.v1",
		Schema:  "urn:example:orders:drafted:v1",
	}
	tamperedMsg, err := appliedBinding.Encode(validPub.EventID, entity, 1, time.Now().UTC(), []byte("tampered"))
	check(t, err)
	tamperedPub, err := outbox.New("PROJECTIONS", tamperedMsg)
	check(t, err)

	wrongSubjectMsg, err := drafted.Encode(validPub.EventID, time.Now().UTC(), &v1.OrderDrafted{
		DraftId: entity, ProductId: "81254c63-9f7d-46c1-8134-479092e76ebb", Quantity: new(int32(2)),
		Currency: "USD", AmountMinor: new(int64(240)), OfferRevision: new(int64(8)),
	})
	check(t, err)
	wrongSubjectPub, err := outbox.New("PROJECTIONS", wrongSubjectMsg)
	check(t, err)

	unknownEventMsg, err := appliedBinding.Encode(uuid.NewV7().String(), entity, 1, time.Now().UTC(), first.Data)
	check(t, err)
	unknownEventPub, err := outbox.New("PROJECTIONS", unknownEventMsg)
	check(t, err)

	wrongDestPub := validPub
	wrongDestPub.Destination = "ORDERS"

	for _, tc := range []struct {
		name    string
		jobID   int64
		pub     outbox.PublishEventV1
		wantErr error
	}{
		{"wrong_destination", jobID + 9999, wrongDestPub, outbox.ErrInvalid},
		{"wrong_subject", jobID + 9999, wrongSubjectPub, outbox.ErrInvalid},
		{"tampered_binding", jobID, tamperedPub, outbox.ErrInvalid},
		{"unknown_job_id", jobID + 9999, validPub, pgx.ErrNoRows},
		{"unknown_event_id", jobID, unknownEventPub, pgx.ErrNoRows},
	} {
		t.Run(tc.name, func(t *testing.T) {
			subCtx := t.Context()
			relayWorker := newRefusingRelayWorker(t, store)
			if err := store.Authorize(subCtx, tc.jobID, tc.pub); !errors.Is(err, tc.wantErr) {
				t.Fatalf("Authorize(%s) = %v, want %v", tc.name, err, tc.wantErr)
			}
			job := &river.Job[outbox.PublishEventV1]{
				JobRow: &rivertype.JobRow{ID: tc.jobID, Queue: outbox.Queue},
				Args:   tc.pub,
			}
			if err := relayWorker.Work(subCtx, job); !errors.Is(err, relay.ErrNotAuthorized) {
				t.Fatalf("relay.Work(%s) = %v, want ErrNotAuthorized", tc.name, err)
			}
		})
	}

	_, err = admin.Exec(ctx, `UPDATE app.projection_changes
		SET status='conflict', continuation_id=NULL, publication_job_id=NULL, publication_binding=NULL
		WHERE publication_job_id=$1`, jobID)
	check(t, err)
	if err := store.Authorize(ctx, jobID, validPub); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("Authorize non-applied change = %v, want pgx.ErrNoRows", err)
	}
	relayWorker := newRefusingRelayWorker(t, store)
	job := &river.Job[outbox.PublishEventV1]{
		JobRow: &rivertype.JobRow{ID: jobID, Queue: outbox.Queue},
		Args:   validPub,
	}
	if err := relayWorker.Work(ctx, job); !errors.Is(err, relay.ErrNotAuthorized) {
		t.Fatalf("relay.Work non-applied change = %v, want ErrNotAuthorized", err)
	}
}

func TestProjectionProductIDMismatchQuarantined(t *testing.T) {
	cluster := db(t)
	pool, store := worker(t, cluster.Config("projection_worker"))
	const (
		product1 = "81254c63-9f7d-46c1-8134-479092e76ebb"
		product2 = "f67b0859-0f61-4d4a-9498-2065ce0a5874"
	)

	t.Run("in_order", func(t *testing.T) {
		ctx := t.Context()
		rev1 := messageWithProduct(t, entity, product1, 1, 2)
		rev2 := messageWithProduct(t, entity, product2, 2, 3)
		check(t, inbox.Process(ctx, pool, inbox.Delivery{
			Message: rev1, LogicalConsumer: logical, Stream: "ORDERS", Generation: "test", Sequence: 1,
		}, store.Apply))
		if err := inbox.Process(ctx, pool, inbox.Delivery{
			Message: rev2, LogicalConsumer: logical, Stream: "ORDERS", Generation: "test", Sequence: 2,
		}, store.Apply); !errors.Is(err, inbox.ErrQuarantined) {
			t.Fatalf("mismatched product_id rev 2 = %v, want ErrQuarantined", err)
		}
		inspect(t, cluster, `SELECT (SELECT revision=1 AND product_id=$1 AND quantity=2 FROM app.projection WHERE entity=$2)
			AND (SELECT count(*)=1 FROM app.inbox WHERE ce_subject=$2::text)
			AND (SELECT count(*)=1 FROM app.river_job)
			AND (SELECT failure_code='conflict' AND stream_sequence=2 FROM app.inbox_quarantine WHERE event_id=$3)`,
			product1, entity, event.ExtractID(rev2))
	})

	t.Run("out_of_order_repair", func(t *testing.T) {
		ctx := t.Context()
		rev1 := messageWithProduct(t, other, product1, 1, 2)
		rev2 := messageWithProduct(t, other, product2, 2, 3)
		check(t, inbox.Process(ctx, pool, inbox.Delivery{
			Message: rev2, LogicalConsumer: logical, Stream: "ORDERS", Generation: "test", Sequence: 3,
		}, store.Apply))
		check(t, inbox.Process(ctx, pool, inbox.Delivery{
			Message: rev1, LogicalConsumer: logical, Stream: "ORDERS", Generation: "test", Sequence: 4,
		}, store.Apply))
		if repaired, err := store.Repair(ctx, logical); err != nil || !repaired {
			t.Fatalf("Repair mismatched product_id = (repaired=%v, err=%v), want (true, nil)", repaired, err)
		}
		inspect(t, cluster, `SELECT (SELECT revision=1 AND product_id=$1 AND quantity=2 FROM app.projection WHERE entity=$2)
			AND (SELECT status='conflict' FROM app.projection_changes WHERE event_id=$3)
			AND NOT EXISTS (SELECT FROM app.inbox WHERE event_id=$3)
			AND (SELECT failure_code='conflict' AND stream_sequence=3 FROM app.inbox_quarantine WHERE event_id=$3)`,
			product1, other, event.ExtractID(rev2))
	})
}
