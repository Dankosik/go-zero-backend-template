//go:build messaging

package resilience_test

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/inbox/reconcile"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/probe"
	orders "example.com/backend/tests/adoption/testdata/messaging/services/orders/rehearsal"
	"example.com/backend/tests/fixtures/pgtest"
)

type acceptedOrder struct {
	Key         string
	Response    orders.Response
	Event       outbox.PublishEventV1
	Binding     []byte
	ConfirmedAt uint64
}

func orderExport(t *testing.T, db *pgtest.Cluster) []acceptedOrder {
	t.Helper()
	ctx := t.Context()
	conn, err := pgx.Connect(ctx, db.DSN("orders_migrator"))
	restoreCheck(t, err)
	defer conn.Close(ctx)
	rows, err := conn.Query(ctx, `SELECT r.idempotency_key::text, r.response, j.args, r.publication_binding, (j.metadata->'publication'->>'sequence')::bigint
        FROM app.draft_request r JOIN app.order_draft d USING(tenant_id,draft_id,principal_id,idempotency_key)
        JOIN app.river_job j ON r.publication_job_id=j.id AND r.event_id::text=j.args->>'event_id'
        JOIN app.river_job expiry ON expiry.args->>'draft_id'=d.draft_id::text
        WHERE j.state='completed' AND j.kind='publish_event_v1'
        AND expiry.kind='order_draft_expiry_v1' AND expiry.state='scheduled'
        AND d.draft_id::text=r.response->>'draftId' AND r.http_status=201
        ORDER BY j.id`)
	restoreCheck(t, err)
	history, err := pgx.CollectRows(rows, pgx.RowToStructByPos[acceptedOrder])
	restoreCheck(t, err)
	for _, order := range history {
		binding := order.Event.Binding()
		if !bytes.Equal(binding[:], order.Binding) {
			t.Fatal("publication no longer matches the original decision")
		}
	}
	return history
}

func publishOrder(t *testing.T, db *pgtest.Cluster, b *isolatedBroker, key string, seq uint64) acceptedOrder {
	t.Helper()
	app := recoveryPool(t, db, "orders_app")
	restoreCheck(t, orders.Save(t.Context(), app, key))
	worker := recoveryPool(t, db, "orders_worker")
	client := jetstream.Client{JS: b}
	reg := jobs.NewRegistry()
	orders.RegisterExpiry(reg, worker)
	jobs.Register(reg, outbox.Queue, 1, &relay.Worker{
		Authorize: func(ctx context.Context, id int64, pub outbox.PublishEventV1) error {
			return orders.Check(ctx, worker, id, pub)
		}, Publish: client.Publish,
	})
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	done := make(chan error, 1)
	go func() { done <- jobs.Run(ctx, worker, reg) }()
	defer func() {
		cancel()
		restoreCheck(t, <-done)
	}()
	awaitRecovery(t, "River publication completion", func() bool {
		var completed bool
		restoreCheck(t, app.QueryRow(ctx, `SELECT j.state='completed' FROM app.draft_request r JOIN app.river_job j
            ON j.id=r.publication_job_id WHERE r.idempotency_key=$1`, key).Scan(&completed))
		return completed
	})
	rows := orderExport(t, db)
	if len(rows) == 0 {
		t.Fatal("missing order, saved reply, scheduled expiry or completed publication")
	}
	item := rows[len(rows)-1]
	if item.Key != key || item.ConfirmedAt != seq {
		t.Fatal("wrong publication confirmation in owner history")
	}
	assertOriginal(t, b, item.Event, seq)
	return item
}

func auditExport(t *testing.T, db *pgtest.Cluster) string {
	t.Helper()
	ctx := t.Context()
	conn, err := pgx.Connect(ctx, db.DSN("audit_worker"))
	restoreCheck(t, err)
	defer conn.Close(ctx)
	var report string
	restoreCheck(t, conn.QueryRow(ctx, `SELECT jsonb_agg(jsonb_build_array(i.event_id,i.payload_sha256,i.ce_time_raw,
        e.draft_id,e.product_id,e.quantity,e.amount_minor,e.currency,e.offer_revision) ORDER BY i.event_id)::text
        FROM app.inbox i JOIN app.audit_entry e USING(logical_consumer,event_id)
        WHERE i.logical_consumer=$1`, auditSubscriber).Scan(&report))
	return report
}

func rebuildStream(t *testing.T, target *pgtest.Cluster, snapshot string, history []acceptedOrder) (*isolatedBroker, js.Consumer) {
	t.Helper()
	ctx := t.Context()
	b, consumer := restoreStream(t, snapshot, 1, 1)
	pool := recoveryPool(t, target, "audit_worker")
	assertOriginal(t, b, history[0].Event, 1)
	if _, err := subscription("original").Scan(ctx, pool, b, 0); !errors.Is(err, reconcile.ErrGeneration) {
		t.Fatal("a restored stream reused the original coverage")
	}
	sub := subscription("rebuilt")
	restoreCheck(t, sub.Register(ctx, pool, b, 1, 0))
	stream, err := b.Stream(ctx, draftStream)
	restoreCheck(t, err)
	cfg := stream.CachedInfo().Config
	brief := cfg
	brief.MaxAge = time.Second
	brief.Duplicates = 100 * time.Millisecond
	_, err = b.UpdateStream(ctx, brief)
	restoreCheck(t, err)
	awaitRecovery(t, "expiry of the backed-up original", func() bool {
		info, err := stream.Info(ctx)
		return err == nil && info.State.FirstSeq == 2 && info.State.Msgs == 0
	})
	if _, err := stream.GetMsg(ctx, 1); !errors.Is(err, js.ErrMsgNotFound) {
		t.Fatalf("no proof of expired original: %v", err)
	}
	_, err = b.UpdateStream(ctx, cfg)
	restoreCheck(t, err)
	report, err := sub.Scan(ctx, pool, b, 0)
	restoreCheck(t, err)
	if report.OpenRanges != 1 || report.ThroughSequence != 1 {
		t.Fatal("expired original did not block coverage")
	}
	requireFenced(t, target, "orders_app", "53300")
	for i, index := range []int{2, 1, 0} {
		seq := uint64(i + 2)
		pub := history[index].Event
		republish(t, b, pub, seq)
		replay(t, pool, consumer, sub.Generation, seq)
		if !applied(t, pool, pub) {
			t.Fatalf("missing audit result after repair at %d", seq)
		}
	}
	owner := recoveryPool(t, target, "audit_migrator")
	tag, err := owner.Exec(ctx, `UPDATE app.inbox_reconcile_gaps
        SET state='verified', resolved_by='audit-owner', resolved_at=clock_timestamp(),
            note='Orders binding matched saved Audit result and replacement sequence 4'
        WHERE logical_consumer=$1 AND stream_generation=$2 AND state='open'
        AND from_sequence=1 AND to_sequence=1`, auditSubscriber, sub.Generation)
	restoreCheck(t, err)
	if tag.RowsAffected() != 1 {
		t.Fatal("wrong gap closed")
	}
	report, err = sub.Scan(ctx, pool, b, 0)
	restoreCheck(t, err)
	if report.OpenRanges != 0 || report.Captured != 0 || report.Pending != 0 || report.ThroughSequence != 4 {
		t.Fatalf("incomplete rebuilt delivery history: %+v", report)
	}
	return b, consumer
}

func TestStaggeredRestore(t *testing.T) {
	ctx := t.Context()
	source := pgtest.Start(t)
	source.Provision(t, messagingOwners, "orders", "app,worker")
	source.Provision(t, messagingOwners, "audit", "worker")
	pool := recoveryPool(t, source, "audit_worker")
	b := startIsolatedBroker(t, 1)
	stream := b.provision(t, draftStream, draftSubject)
	c := auditPull(t, stream, auditDurable, 1, 10*time.Second)
	restoreCheck(t, subscription("original").Register(ctx, pool, b, 1, 0))
	first := publishOrder(t, source, b, uuid.NewString(), 1)
	captureAndRepair(t, b, pool, first.Event)
	replay(t, pool, c, "original", 1)
	earlyOrders := dumpOwner(t, source, "orders")
	earlyStream := b.backup(t)
	earlyAudit := dumpOwner(t, source, "audit")
	publishOrder(t, source, b, uuid.NewString(), 2)
	publishOrder(t, source, b, uuid.NewString(), 3)
	earlyCursor := b.backup(t)
	replay(t, pool, c, "original", 2)
	replay(t, pool, c, "original", 3)
	provider := uncertainPayment(t, source)
	latestOrders := dumpOwner(t, source, "orders")
	latestStream := b.backup(t)
	expected := orderExport(t, source)
	auditReport := auditExport(t, source)
	if len(expected) != 3 || expected[1].Event.EventID == expected[2].Event.EventID {
		t.Fatal("expected three distinct orders")
	}

	start := time.Now()
	fenceSource(t, source)
	b.nodes["node0"].kill(t)
	target := pgtest.Start(t)
	target.Prepare(t, "orders", "app,worker")
	target.Prepare(t, "audit", "worker")
	probe.PSQL(t, target.Container, "postgres", "ALTER ROLE orders_app CONNECTION LIMIT 0")
	restoreOwner(t, target, "orders", earlyOrders)
	surviving, _ := restoreStream(t, latestStream, 3, 3)
	for _, order := range expected {
		assertOriginal(t, surviving, order.Event, order.ConfirmedAt)
	}
	if !reflect.DeepEqual(orderExport(t, target), expected[:1]) {
		t.Fatal("producer-behind fault missing")
	}
	requireFenced(t, target, "orders_app", "53300")
	restoreOwner(t, target, "orders", latestOrders)
	ordersReport := orderExport(t, target)
	if !reflect.DeepEqual(ordersReport, expected) {
		t.Fatal("surviving reply or job not preserved during producer recovery")
	}
	restoreOwner(t, target, "audit", earlyAudit)
	subscriber := recoveryPool(t, target, "audit_worker")
	var closed int
	restoreCheck(t, subscriber.QueryRow(ctx, `SELECT count(*) FROM app.inbox_quarantine q
        JOIN app.inbox_recovery r USING(quarantine_id) WHERE q.event_id=$1 AND q.resolution_state='resolved_redriven'
        AND r.result='applied' AND r.action='redrive'`, first.Event.EventID).Scan(&closed))
	if closed != 1 || !applied(t, subscriber, first.Event) || applied(t, subscriber, expected[1].Event) || applied(t, subscriber, expected[2].Event) {
		t.Fatal("restored audit cut or recovery decision differs")
	}
	current, err := surviving.Stream(ctx, draftStream)
	restoreCheck(t, err)
	restored := subscription("surviving")
	restoreCheck(t, restored.Register(ctx, subscriber, surviving, 1, 0))
	recovery := auditPull(t, current, "AUDIT_RECOVERY", 2, 10*time.Second)
	replay(t, subscriber, recovery, restored.Generation, 2)
	replay(t, subscriber, recovery, restored.Generation, 3)
	report, err := restored.Scan(ctx, subscriber, surviving, 0)
	restoreCheck(t, err)
	if report.ThroughSequence != 3 || report.Captured != 0 || report.OpenRanges != 0 || auditExport(t, target) != auditReport {
		t.Fatal("lost effects despite recovery pull")
	}
	_, behind := restoreStream(t, earlyCursor, 3, 1)
	replay(t, subscriber, behind, "cursor-behind", 2)
	replay(t, subscriber, behind, "cursor-behind", 3)
	if auditExport(t, target) != auditReport {
		t.Fatal("repeated delivery changed audit outcomes")
	}
	rebuilt, resumed := rebuildStream(t, target, earlyStream, ordersReport)
	requireFenced(t, target, "orders_app", "53300")
	provider.reconcile(t, target)
	if auditExport(t, target) != auditReport {
		t.Fatal("rebuilt stream conflicts with surviving audit history")
	}
	probe.PSQL(t, target.Container, "postgres", "ALTER ROLE orders_app CONNECTION LIMIT -1")
	restoreCheck(t, orders.Save(ctx, recoveryPool(t, target, "orders_app"), first.Key))
	if !reflect.DeepEqual(orderExport(t, target), expected) {
		t.Fatal("replaying an old key changed the original decision")
	}
	fresh := publishOrder(t, target, rebuilt, uuid.NewString(), 5)
	replay(t, subscriber, resumed, "rebuilt", 5)
	if !applied(t, recoveryPool(t, target, "audit_worker"), fresh.Event) || len(orderExport(t, target)) != 4 {
		t.Fatal("failed canary after restoring traffic")
	}
	t.Logf("fence through canary %s, 2 missing producer records, 2 missing effects and 1 expired original recovered, 0 unresolved fixture outcomes", time.Since(start))
}
