//go:build integration

package consumer_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"

	"example.com/backend/examples/messaging/audit/internal/consumer"
	"example.com/backend/examples/messaging/internal/drafted"
	v1 "example.com/backend/examples/messaging/internal/gen/events/orders/v1"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
)

const logical = "audit.order_drafted"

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

func database(t *testing.T) (*pgtest.Cluster, *pgxpool.Pool, *pgx.Conn) {
	t.Helper()
	cluster := pgtest.Start(t)
	cluster.Provision(t, "../..", "audit", "worker")
	pool, err := pgxpool.New(t.Context(), cluster.DSN("audit_worker"))
	check(t, err)
	t.Cleanup(pool.Close)
	admin, err := pgx.Connect(t.Context(), cluster.AdminDSN("audit"))
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		check(t, admin.Close(cleanCtx))
	})
	return cluster, pool, admin
}

func delivery(t *testing.T, seq uint64) inbox.Delivery {
	t.Helper()
	id := uuid.NewV7()
	m, err := drafted.Encode(id.String(), time.Now(), &v1.OrderDrafted{
		DraftId: uuid.New().String(), ProductId: uuid.New().String(), Quantity: new(int32(3)),
		AmountMinor: new(int64(500)), Currency: "USD", OfferRevision: new(int64(7)),
	})
	check(t, err)
	return inbox.Delivery{Message: m, LogicalConsumer: logical, Stream: drafted.Destination, Generation: "g1", Sequence: seq}
}

func expectSQL(t *testing.T, db *pgx.Conn, query string, args ...any) {
	t.Helper()
	var ok bool
	check(t, db.QueryRow(t.Context(), query, args...).Scan(&ok))
	if !ok {
		t.Fatal(query)
	}
}

func awaitWaiter(t *testing.T, db *pgx.Conn, lock string, timeout time.Duration) {
	t.Helper()
	pgtest.AwaitSQL(t, db, timeout, 5*time.Millisecond, `SELECT EXISTS(SELECT FROM pg_locks WHERE NOT granted AND locktype=$1)`, lock)
}

func TestAuditInbox(t *testing.T) {
	_, pool, admin := database(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var logs bytes.Buffer
	prevLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(prevLogger) })
	winner := delivery(t, 1)
	tx, err := pool.Begin(ctx)
	check(t, err)
	var dupWG sync.WaitGroup
	defer func() {
		_ = postgres.Rollback(ctx, tx)
		dupWG.Wait()
	}()
	check(t, consumer.Apply(ctx, tx, winner))
	expectSQL(t, admin, `SELECT NOT EXISTS(SELECT FROM app.inbox) AND NOT EXISTS(SELECT FROM app.audit_entry)`)
	duplicate := winner
	duplicate.Generation = "g2"
	duplicate.Sequence = 2
	duplicate.Message.Header = maps.Clone(winner.Message.Header)
	duplicate.Message.Header["traceparent"] = []string{"00-fcc31d49bcc1eb725ad9875816378ef5-6d3dbac50ca480ed-01"}
	result := make(chan error, 1)
	dupWG.Go(func() { result <- inbox.Process(ctx, pool, duplicate, consumer.Apply) })
	awaitWaiter(t, admin, "transactionid", 3*time.Second)
	check(t, tx.Commit(ctx))
	check(t, <-result)
	dupWG.Wait()
	other := winner
	other.LogicalConsumer = "second.order_drafted"
	check(t, inbox.Process(ctx, pool, other, consumer.Apply))
	var duplicates [][]string
	for line := range strings.SplitSeq(logs.String(), "\n") {
		fields := strings.Fields(line)
		if slices.Contains(fields, "msg=inbox_duplicate") {
			duplicates = append(duplicates, fields)
		}
	}
	if len(duplicates) != 1 || !slices.Contains(duplicates[0], "level=INFO") ||
		!slices.Contains(duplicates[0], "logical_consumer=audit.order_drafted") ||
		!slices.Contains(duplicates[0], "stream=ORDERS") || !slices.Contains(duplicates[0], "sequence=2") ||
		!slices.Contains(duplicates[0], "stream_generation=g2") {
		t.Fatalf("expected one duplicate event at generation g2 sequence 2, got %q", duplicates)
	}

	id, payload, err := drafted.Decode(winner.Message)
	check(t, err)
	occurredAt, err := id.OccurredAt()
	check(t, err)
	changed := winner
	changed.Sequence = 3
	payload.AmountMinor = new(int64(501))
	changed.Message, err = drafted.Encode(id.ID, occurredAt, payload)
	check(t, err)
	quarantine(t, pool, changed)
	changed = winner
	changed.Sequence = 4
	changed.Message.Header = maps.Clone(winner.Message.Header)
	changed.Message.Header["ce-time"] = []string{id.TimeRaw[:len(id.TimeRaw)-1] + "000Z"}
	quarantine(t, pool, changed)
	changed.Sequence = 5
	changed.Message.Header["ce-type"] = []string{"example.orders.drafted.v2"}
	quarantine(t, pool, changed)
	expectSQL(t, admin, `SELECT count(*)=2 AND bool_and(stream_sequence=1 AND payload_sha256=$1 AND ce_time_raw=$2)
        AND (SELECT count(*)=2 AND bool_and(amount_minor=500) FROM app.audit_entry)
        AND (SELECT count(*)=2 FROM app.inbox_quarantine WHERE failure_code='conflict')
        AND (SELECT count(*)=1 FROM app.inbox_quarantine WHERE failure_code='incompatible')
        FROM app.inbox`, id.SHA256, id.TimeRaw)

	invalid := delivery(t, 6)
	invalid.Message.Data = []byte{0, 255, 1, 2}
	invalid.Message.Header = map[string][]string{"ce-id": {"a", "b"}, "Ce-Id": {"c"}, "X-Bad": {"\xff", ""}}
	quarantine(t, pool, invalid)
	quarantine(t, pool, invalid)
	var headers, data []byte
	check(t, admin.QueryRow(ctx, `SELECT original_headers, original_payload FROM app.inbox_quarantine
        WHERE stream_sequence=6 AND failure_class='permanent' AND event_id IS NULL AND attempt_count=2`).Scan(&headers, &data))
	got, err := event.UnmarshalHeader(headers)
	check(t, err)
	if !maps.EqualFunc(got, invalid.Message.Header, slices.Equal) || !bytes.Equal(data, invalid.Message.Data) {
		t.Fatal("incomplete malformed evidence")
	}
	invalid.Message.Data = nil
	if err := inbox.Process(ctx, pool, invalid, consumer.Apply); err == nil || errors.Is(err, inbox.ErrQuarantined) {
		t.Fatal("same coordinates accepted different evidence")
	}
	invalid.Generation = "g2"
	quarantine(t, pool, invalid)
	expectSQL(t, admin, `SELECT count(*)=2 AND sum(attempt_count)=3 FROM app.inbox_quarantine WHERE stream_sequence=6`)

	next := delivery(t, 7)
	_, err = admin.Exec(ctx, "REVOKE INSERT ON app.audit_entry FROM audit_worker")
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, stop := cleanupContext(t)
		defer stop()
		_, _ = admin.Exec(cleanCtx, "GRANT INSERT ON app.audit_entry TO audit_worker")
	})
	if err := inbox.Process(ctx, pool, next, consumer.Apply); err == nil || errors.Is(err, inbox.ErrQuarantined) {
		t.Fatal("failed effect accepted")
	}
	expectSQL(t, admin, `SELECT NOT EXISTS(SELECT FROM app.inbox WHERE stream_sequence=7)`)
	exhausted := delivery(t, 8)
	exhausted.Final = true
	quarantine(t, pool, exhausted)
	expectSQL(t, admin, `SELECT NOT EXISTS(SELECT FROM app.inbox WHERE stream_sequence=8)
		AND EXISTS(SELECT FROM app.inbox_quarantine WHERE stream_sequence=8
			AND failure_code='exhausted' AND failure_class='transient' AND original_payload=$1)`, exhausted.Message.Data)
	_, err = admin.Exec(ctx, `GRANT INSERT ON app.audit_entry TO audit_worker;
		CREATE FUNCTION app.skip_entry() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RETURN NULL; END $$;
		CREATE TRIGGER skip_entry BEFORE INSERT ON app.audit_entry
		FOR EACH ROW EXECUTE FUNCTION app.skip_entry()`)
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, stop := cleanupContext(t)
		defer stop()
		_, _ = admin.Exec(cleanCtx, "DROP TRIGGER IF EXISTS skip_entry ON app.audit_entry; DROP FUNCTION IF EXISTS app.skip_entry()")
	})
	if err := inbox.Process(ctx, pool, next, consumer.Apply); err == nil || errors.Is(err, inbox.ErrQuarantined) {
		t.Fatal("zero-row insert counted as an applied effect")
	}
	expectSQL(t, admin, `SELECT NOT EXISTS(SELECT FROM app.inbox WHERE stream_sequence=7)`)
	_, err = admin.Exec(ctx, "DROP TRIGGER skip_entry ON app.audit_entry; DROP FUNCTION app.skip_entry()")
	check(t, err)
	check(t, inbox.Process(ctx, pool, next, consumer.Apply))
	expectSQL(t, admin, `SELECT count(*)=3 FROM app.audit_entry`)
}

func quarantine(t *testing.T, pool *pgxpool.Pool, d inbox.Delivery) {
	t.Helper()
	if err := inbox.Process(t.Context(), pool, d, consumer.Apply); !errors.Is(err, inbox.ErrQuarantined) {
		t.Fatalf("want committed quarantine, got %v", err)
	}
}

func TestHandlerCannotForgeQuarantine(t *testing.T) {
	_, pool, admin := database(t)
	b := broker.Start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	forged := func(context.Context, pgx.Tx, inbox.Delivery) error {
		return inbox.ErrQuarantined
	}
	if err := inbox.Process(ctx, pool, delivery(t, 100), forged); err == nil || errors.Is(err, inbox.ErrQuarantined) {
		t.Fatalf("Process allowed handler to forge ErrQuarantined: %v", err)
	}
	expectSQL(t, admin, `SELECT NOT EXISTS(SELECT FROM app.inbox_quarantine) AND NOT EXISTS(SELECT FROM app.inbox)`)

	pub, err := jetstream.Open(ctx, b.Config(broker.Publisher))
	check(t, err)
	t.Cleanup(pub.Conn.Close)
	client, sub := subscriber(t, b)
	runner, err := inbox.NewSubscriber(ctx, pool)
	check(t, err)

	msg := delivery(t, 0).Message
	ack, err := pub.Publish(ctx, drafted.Destination, &nats.Msg{Subject: msg.Subject, Header: msg.Header, Data: msg.Data})
	check(t, err)

	firstCtx, stopFirst := context.WithTimeout(ctx, 5*time.Second)
	defer stopFirst()
	var logs bytes.Buffer
	prevLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(prevLogger) })
	handled := false
	err = runner.Run(firstCtx, sub, logical, "g2", func(work context.Context, tx pgx.Tx, d inbox.Delivery) error {
		handled = true
		stopFirst()
		return forged(work, tx, d)
	})
	check(t, err)
	if !handled {
		t.Fatal("subscriber returned without delivering message to forged handler")
	}
	var received []string
	for line := range strings.SplitSeq(logs.String(), "\n") {
		fields := strings.Fields(line)
		if slices.Contains(fields, "msg=inbox_received") {
			received = fields
			break
		}
	}
	if !slices.Contains(received, "stream_generation=g2") {
		t.Fatalf("expected received event at generation g2, got %q", received)
	}
	expectSQL(t, admin, `SELECT NOT EXISTS(SELECT FROM app.inbox_quarantine) AND NOT EXISTS(SELECT FROM app.audit_entry)`)
	info, err := sub.Info(ctx)
	check(t, err)
	if info.Delivered.Consumer != 1 || info.AckFloor.Stream != 0 {
		t.Fatalf("forged ErrQuarantined terminated message without quarantine: delivered=%d ack_floor=%d", info.Delivered.Consumer, info.AckFloor.Stream)
	}

	check(t, once(ctx, sub, runner))
	expectSQL(t, admin, `SELECT count(*)=1 FROM app.audit_entry`)
	expectSQL(t, admin, `SELECT NOT EXISTS(SELECT FROM app.inbox_quarantine)`)
	info, err = sub.Info(ctx)
	check(t, err)
	if info.Delivered.Consumer != 2 || info.AckFloor.Stream != ack.Sequence || info.NumAckPending != 0 {
		t.Fatalf("redelivery after forged ErrQuarantined did not commit cleanly: %+v", info)
	}
	check(t, client.Drain(ctx))
}
