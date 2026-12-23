//go:build integration

package consumer_test

import (
	"context"
	"errors"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/examples/messaging/audit/internal/consumer"
	"example.com/backend/examples/messaging/internal/drafted"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
)

func subscriber(t *testing.T, b *broker.Server) (*jetstream.Client, js.Consumer) {
	t.Helper()
	client, err := jetstream.Open(t.Context(), b.Config(broker.Subscriber))
	check(t, err)
	t.Cleanup(client.Conn.Close)
	sub, err := client.Bind(t.Context(), jetstream.ConsumerSpec{Stream: drafted.Destination, Durable: "AUDIT_ORDER_DRAFTED", Subject: drafted.Subject, HandlerBudget: inbox.HandlerBudget})
	check(t, err)
	return client, sub
}

func once(ctx context.Context, sub js.Consumer, runner *inbox.Subscriber) error {
	ctx, stop := context.WithTimeout(ctx, 7*time.Second)
	defer stop()
	err := runner.Run(ctx, sub, logical, "g1", func(work context.Context, tx pgx.Tx, d inbox.Delivery) error {
		stop()
		return consumer.Apply(work, tx, d)
	})
	if err != nil {
		return err
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return ctx.Err()
	}
	return nil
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

func TestPullOne(t *testing.T) {
	_, pool, admin := database(t)
	b := broker.Start(t)
	ctx := t.Context()
	runner, err := inbox.NewSubscriber(ctx, pool)
	check(t, err)
	pub, err := jetstream.Open(ctx, b.Config(broker.Publisher))
	check(t, err)
	defer pub.Conn.Close()
	provisioner, err := jetstream.Open(ctx, b.Config(broker.Provisioner))
	check(t, err)
	defer provisioner.Conn.Close()
	client, sub := subscriber(t, b)
	cfg := sub.CachedInfo().Config
	if cfg.MaxRequestBatch != 1 {
		t.Fatalf("reference max_batch=%d", cfg.MaxRequestBatch)
	}
	var last uint64
	for _, limit := range []int{1, 2} {
		if limit != cfg.MaxRequestBatch {
			cfg.MaxRequestBatch = limit
			_, err = provisioner.JS.UpdateConsumer(ctx, drafted.Destination, cfg)
			check(t, err)
			sub, err = client.Bind(ctx, jetstream.ConsumerSpec{Stream: drafted.Destination, Durable: cfg.Durable, Subject: drafted.Subject, HandlerBudget: inbox.HandlerBudget})
			check(t, err)
		}
		if sub.CachedInfo().Config.MaxRequestBatch != limit {
			t.Fatalf("expected effective max_batch=%d", limit)
		}
		for range 2 {
			msg := delivery(t, last+1).Message
			ack, err := pub.Publish(ctx, drafted.Destination, &nats.Msg{Subject: msg.Subject, Header: msg.Header, Data: msg.Data})
			check(t, err)
			last = ack.Sequence
		}
		run, stop := context.WithTimeout(ctx, 5*time.Second)
		err = runner.Run(run, sub, logical, "g1", func(work context.Context, tx pgx.Tx, d inbox.Delivery) error {
			info, err := sub.Info(work)
			check(t, err)
			if info.NumAckPending != 1 || info.NumPending != last-d.Sequence || info.AckFloor.Stream+1 != d.Sequence {
				t.Fatalf("max_batch=%d sequence=%d in flight=%d pending=%d ack=%d",
					limit, d.Sequence, info.NumAckPending, info.NumPending, info.AckFloor.Stream)
			}
			if d.Sequence == last {
				stop()
			}
			return consumer.Apply(work, tx, d)
		})
		stop()
		check(t, err)
		info, err := sub.Info(ctx)
		check(t, err)
		if info.AckFloor.Stream != last || info.NumAckPending != 0 {
			t.Fatalf("max_batch=%d missing confirmed ACK for %d", limit, last)
		}
		expectSQL(t, admin, "SELECT count(*)=$1 FROM app.audit_entry", last)
	}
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
	runner, err := inbox.NewSubscriber(ctx, pool)
	check(t, err)
	_, err = admin.Exec(ctx, "REVOKE INSERT ON app.inbox_quarantine FROM audit_worker")
	check(t, err)
	malformed := &nats.Msg{Subject: drafted.Subject, Header: nats.Header{"X-Audit": {"one", "two"}}, Data: []byte("malformed")}
	ack, err := pub.JS.PublishMsg(ctx, malformed)
	check(t, err)
	if _, err := inbox.NewSubscriber(ctx, pool); err == nil {
		t.Fatal("started without quarantine grants")
	}
	info, err := sub.Info(ctx)
	check(t, err)
	if info.Delivered.Consumer != 0 || info.NumPending != 1 {
		t.Fatal("startup denial consumed an attempt")
	}
	check(t, once(ctx, sub, runner))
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
	waiting, err := inbox.NewSubscriber(ctx, blocked)
	check(t, err)
	completed := make(chan error, 1)
	go func() { completed <- once(ctx, sub, waiting) }()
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
	check(t, <-completed)
	info, err = sub.Info(ctx)
	check(t, err)
	if info.NumAckPending != 1 || info.AckFloor.Stream != 0 || info.Delivered.Consumer != 2 {
		t.Fatal("uncertain quarantine was acknowledged")
	}
	check(t, once(ctx, sub, runner))
	expectSQL(t, admin, `SELECT count(*)=1 AND max(attempt_count)=2 FROM app.inbox_quarantine`)
	info, err = sub.Info(ctx)
	check(t, err)
	if info.NumAckPending != 0 || info.Delivered.Consumer != 3 {
		t.Fatal("durable quarantine did not terminate final delivery")
	}

	valid := delivery(t, 2).Message
	_, err = admin.Exec(ctx, `CREATE CONSTRAINT TRIGGER hold_entry AFTER INSERT ON app.audit_entry
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.hold_capture();
        SELECT pg_advisory_lock(931)`)
	check(t, err)
	gate, blocked = throughGate(t, cluster)
	waiting, err = inbox.NewSubscriber(ctx, blocked)
	check(t, err)
	ack, err = pub.Publish(ctx, drafted.Destination, &nats.Msg{Subject: valid.Subject, Header: valid.Header, Data: valid.Data})
	check(t, err)
	go func() { completed <- once(ctx, sub, waiting) }()
	awaitWaiter(t, admin, "advisory", inbox.HandlerBudget)
	gate.Hold()
	expectSQL(t, admin, `SELECT pg_advisory_unlock(931)`)
	gate.Wait(t)
	expectSQL(t, admin, `SELECT count(*)=1 FROM app.audit_entry`)
	client.Conn.Close()
	gate.Release()
	check(t, <-completed)
	replacement, sub := subscriber(t, b)
	info, err = sub.Info(ctx)
	check(t, err)
	if info.NumAckPending != 1 || info.AckFloor.Stream >= ack.Sequence {
		t.Fatal("acknowledged despite disconnected client")
	}
	check(t, once(ctx, sub, runner))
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
	err = runner.Run(ctx, sub, logical, "g1", func(ctx context.Context, tx pgx.Tx, d inbox.Delivery) error {
		if err := consumer.Apply(ctx, tx, d); err != nil {
			return err
		}
		panic(marker)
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
	check(t, once(ctx, sub, runner))
	expectSQL(t, admin, `SELECT count(*)=2 FROM app.audit_entry`)
	check(t, replacement.Drain(ctx))
}
