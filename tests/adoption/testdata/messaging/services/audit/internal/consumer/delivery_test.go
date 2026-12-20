//go:build messaging

package consumer_test

import (
	"context"
	"errors"
	"net/netip"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/tests/adoption/testdata/messaging/internal/drafted"
	"example.com/backend/tests/adoption/testdata/messaging/services/audit/internal/consumer"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"
)

func subscriber(t *testing.T, b *broker.Server) (*jetstream.Client, js.Consumer) {
	t.Helper()
	client, err := jetstream.Open(t.Context(), b.Config(broker.Subscriber))
	check(t, err)
	t.Cleanup(client.Conn.Close)
	sub, err := client.Bind(t.Context(), drafted.Destination, "AUDIT_ORDER_DRAFTED", drafted.Subject, inbox.HandlerBudget)
	check(t, err)
	return client, sub
}

func once(ctx context.Context, sub js.Consumer, pool *pgxpool.Pool, disconnect *jetstream.Client) error {
	ctx, stop := context.WithTimeout(ctx, 7*time.Second)
	defer stop()
	var outcome error
	err := inbox.Run(ctx, sub, logical, "g1", func(work context.Context, d inbox.Delivery) error {
		stop()
		outcome = inbox.Process(work, pool, d, consumer.Apply)
		if disconnect != nil {
			disconnect.Conn.Close()
		}
		return outcome
	})
	if err != nil {
		return err
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return ctx.Err()
	}
	return outcome
}

func throughGate(t *testing.T, cluster *pgtest.Cluster) (*pgtest.Gate, *pgxpool.Pool) {
	t.Helper()
	gate := cluster.Gate(t, "audit_worker")
	config, err := pgxpool.ParseConfig(cluster.DSN("audit_worker"))
	check(t, err)
	addr, err := netip.ParseAddrPort(gate.Config.Address)
	check(t, err)
	config.ConnConfig.Port = addr.Port()
	pool, err := pgxpool.NewWithConfig(t.Context(), config)
	check(t, err)
	t.Cleanup(pool.Close)
	return gate, pool
}

func TestAuditDelivery(t *testing.T) {
	cluster, pool, admin := database(t)
	b := broker.Start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	pub, err := jetstream.Open(ctx, b.Config(broker.Publisher))
	check(t, err)
	defer pub.Conn.Close()
	client, sub := subscriber(t, b)
	_, err = admin.Exec(ctx, "REVOKE INSERT ON app.inbox_quarantine FROM audit_worker")
	check(t, err)
	malformed := &nats.Msg{Subject: drafted.Subject, Header: nats.Header{"X-Audit": {"one", "two"}}, Data: []byte("malformed")}
	ack, err := pub.JS.PublishMsg(ctx, malformed)
	check(t, err)
	if err := once(ctx, sub, pool, nil); err == nil || errors.Is(err, inbox.ErrQuarantined) || errors.Is(err, inbox.ErrUncertain) {
		t.Fatalf("copy denied, got %v", err)
	}
	start := time.Now()
	expectSQL(t, admin, `SELECT NOT EXISTS(SELECT FROM app.inbox_quarantine)`)
	_, err = admin.Exec(ctx, `GRANT INSERT ON app.inbox_quarantine TO audit_worker;
        CREATE FUNCTION app.hold_capture() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN PERFORM pg_advisory_xact_lock(931); RETURN NEW; END $$;
        CREATE CONSTRAINT TRIGGER hold_capture AFTER INSERT ON app.inbox_quarantine
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.hold_capture();
        SELECT pg_advisory_lock(931)`)
	check(t, err)
	gate, blocked := throughGate(t, cluster)
	completed := make(chan error, 1)
	go func() { completed <- once(ctx, sub, blocked, nil) }()
	awaitWaiter(t, admin, "advisory", sub.CachedInfo().Config.AckWait+inbox.HandlerBudget)
	if elapsed := time.Since(start); elapsed < inbox.HandlerBudget {
		t.Fatalf("transient failure retried after %s, before the handler budget", elapsed)
	}
	expectSQL(t, admin, `SELECT NOT EXISTS(SELECT FROM app.inbox_quarantine)`)
	gate.Hold()
	expectSQL(t, admin, `SELECT pg_advisory_unlock(931)`)
	gate.Wait(t)
	headers, err := event.MarshalHeader(malformed.Header)
	check(t, err)
	expectSQL(t, admin, `SELECT count(*)=1 FROM app.inbox_quarantine WHERE stream_sequence=$1
		AND event_id IS NULL AND original_headers=$2 AND original_payload=$3`, ack.Sequence, headers, malformed.Data)
	gate.Drop()
	if err := <-completed; !errors.Is(err, inbox.ErrUncertain) {
		t.Fatalf("expected unknown copy commit, got %v", err)
	}
	info, err := sub.Info(ctx)
	check(t, err)
	if info.NumAckPending != 1 || info.AckFloor.Stream != 0 || info.Delivered.Consumer != 2 {
		t.Fatal("uncertain quarantine was acknowledged")
	}
	if err := once(ctx, sub, pool, nil); !errors.Is(err, inbox.ErrQuarantined) {
		t.Fatalf("missing final delivery, got %v", err)
	}
	expectSQL(t, admin, `SELECT count(*)=1 AND max(attempt_count)=2 FROM app.inbox_quarantine`)
	info, err = sub.Info(ctx)
	check(t, err)
	if info.NumAckPending != 0 || info.Delivered.Consumer != 3 {
		t.Fatal("durable quarantine did not terminate final delivery")
	}

	valid := delivery(t, 2).Message
	ack, err = pub.Publish(ctx, drafted.Destination, &nats.Msg{Subject: valid.Subject, Header: valid.Header, Data: valid.Data})
	check(t, err)
	check(t, once(ctx, sub, pool, client))
	expectSQL(t, admin, `SELECT count(*)=1 FROM app.audit_entry`)
	replacement, sub := subscriber(t, b)
	info, err = sub.Info(ctx)
	check(t, err)
	if info.NumAckPending != 1 || info.AckFloor.Stream >= ack.Sequence {
		t.Fatal("acknowledged despite disconnected client")
	}
	check(t, once(ctx, sub, pool, nil))
	info, err = sub.Info(ctx)
	check(t, err)
	if info.NumAckPending != 0 || info.AckFloor.Stream != ack.Sequence || info.Delivered.Consumer != 5 {
		t.Fatal("redelivery not confirmed")
	}
	expectSQL(t, admin, `SELECT count(*)=1 AND (SELECT count(*)=1 FROM app.inbox) FROM app.audit_entry`)

	next := delivery(t, 3).Message
	ack, err = pub.Publish(ctx, drafted.Destination, &nats.Msg{Subject: next.Subject, Header: next.Header, Data: next.Data})
	check(t, err)
	const marker = "sensitive-handler-marker"
	err = inbox.Run(ctx, sub, logical, "g1", func(work context.Context, d inbox.Delivery) error {
		return inbox.Process(work, pool, d, func(ctx context.Context, tx pgx.Tx, d inbox.Delivery) error {
			if err := consumer.Apply(ctx, tx, d); err != nil {
				return err
			}
			panic(marker)
		})
	})
	if err == nil || strings.Contains(err.Error(), marker) {
		t.Fatal("expected a classified error after handler panic")
	}
	expectSQL(t, admin, `SELECT NOT EXISTS(SELECT FROM app.inbox WHERE stream_sequence=$1)
		AND (SELECT count(*)=1 FROM app.audit_entry)`, ack.Sequence)
	info, err = sub.Info(ctx)
	check(t, err)
	if info.NumAckPending != 1 {
		t.Fatal("handler panic lost the delivery")
	}
	check(t, once(ctx, sub, pool, nil))
	expectSQL(t, admin, `SELECT count(*)=2 FROM app.audit_entry`)
	check(t, replacement.Drain(ctx))
}
