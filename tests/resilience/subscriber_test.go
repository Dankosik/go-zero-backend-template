//go:build integration

package resilience_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"

	"example.com/backend/examples/messaging/audit/integration"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
)

func requireSubscriber(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func pollUntil(t *testing.T, ctx context.Context, interval time.Duration, desc string, check func() (bool, error)) {
	t.Helper()
	pending := errors.New(desc)
	_, err := backoff.Retry(ctx, func() (struct{}, error) {
		ok, err := check()
		if err != nil {
			return struct{}{}, backoff.Permanent(err)
		}
		if ok {
			return struct{}{}, nil
		}
		return struct{}{}, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(interval)), backoff.WithMaxElapsedTime(0))
	requireSubscriber(t, err)
}

func TestInboxCommitSignals(t *testing.T) {
	const (
		logicalConsumer = "audit.order_drafted"
		streamName      = "ORDERS"
		generation      = "g1"
		durable         = "AUDIT_ORDER_DRAFTED"
	)

	owner := pgtest.Start(t)
	owner.Provision(t, "../../examples/messaging/audit", "audit", "worker")
	pool, err := pgxpool.New(t.Context(), owner.DSN("audit_worker"))
	requireSubscriber(t, err)
	t.Cleanup(pool.Close)

	server := broker.StartProjection(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	t.Cleanup(cancel)

	connect := func(role string) *jetstream.Client {
		c, err := jetstream.Open(ctx, server.Config(role))
		requireSubscriber(t, err)
		t.Cleanup(c.Conn.Close)
		return c
	}
	publisher := connect(broker.Publisher)
	subscriber := connect(broker.Subscriber)
	observer := connect(broker.AuditObserver)

	send := func(m event.Message, seq uint64) {
		t.Helper()
		ack, err := publisher.JS.PublishMsg(ctx, &nats.Msg{Subject: m.Subject, Header: m.Header, Data: m.Data})
		requireSubscriber(t, err)
		if ack.Duplicate || ack.Sequence != seq {
			t.Fatalf("publication at %d: %+v", seq, ack)
		}
	}

	admin, err := pgx.Connect(ctx, owner.AdminDSN("audit"))
	requireSubscriber(t, err)
	defer func() {
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = admin.Close(cleanCtx)
	}()
	_, err = admin.Exec(ctx, `CREATE FUNCTION app.reject_commit() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			RAISE EXCEPTION USING ERRCODE=current_setting('test.sqlstate');
		END $$;
		CREATE CONSTRAINT TRIGGER reject_commit AFTER INSERT ON app.audit_entry
		DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
		WHEN (current_setting('test.sqlstate', true) <> '') EXECUTE FUNCTION app.reject_commit()`)
	requireSubscriber(t, err)
	runner, err := inbox.NewSubscriber(ctx, pool)
	requireSubscriber(t, err)
	sub, err := subscriber.JS.Consumer(ctx, streamName, durable)
	requireSubscriber(t, err)
	signals, err := observer.Conn.SubscribeSync("$JS.ACK." + streamName + "." + durable + ".>")
	requireSubscriber(t, err)
	requireSubscriber(t, observer.Conn.FlushWithContext(ctx))
	var samples map[string]event.Message
	raw, err := os.ReadFile("../compatibility/events/drafted.json")
	requireSubscriber(t, err)
	requireSubscriber(t, json.Unmarshal(raw, &samples))
	receive := func(code, want string, attempts uint64, pending int) {
		t.Helper()
		run, stop := context.WithTimeout(ctx, 7*time.Second)
		defer stop()
		handled := false
		err := runner.Run(run, sub, logicalConsumer, generation, func(work context.Context, tx pgx.Tx, d inbox.Delivery) error {
			handled = true
			stop()
			if code == "uncommitted quarantine" {
				return inbox.ErrQuarantined
			}
			if code != "" {
				if _, err := tx.Exec(work, "SELECT set_config('test.sqlstate', $1, true)", code); err != nil {
					return err
				}
			}
			return rehearsal.Apply(work, tx, d)
		})
		requireSubscriber(t, err)
		if !handled {
			t.Fatalf("commit %q: subscriber exited without handling a delivery", code)
		}
		if want != "" {
			got, err := signals.NextMsg(time.Second)
			requireSubscriber(t, err)
			if !strings.HasPrefix(string(got.Data), want) {
				t.Fatalf("commit %q: got %q, want %q", code, got.Data, want)
			}
		}
		pollUntil(t, ctx, 20*time.Millisecond, "waiting for consumer ack pending count", func() (bool, error) {
			info, err := sub.Info(ctx)
			if err != nil {
				return false, err
			}
			if info.Delivered.Consumer != attempts {
				return false, fmt.Errorf("commit %q: got %d attempts, want %d", code, info.Delivered.Consumer, attempts)
			}
			return info.NumAckPending == pending, nil
		})
		requireSubscriber(t, observer.Conn.FlushWithContext(ctx))
		n, _, err := signals.Pending()
		requireSubscriber(t, err)
		if n != 0 {
			t.Fatalf("commit %q: %d unexpected broker signals", code, n)
		}
	}
	send(samples["legacy"], 1)
	receive(pgerrcode.SerializationFailure, "-NAK {", 1, 1)
	receive(pgerrcode.StatementCompletionUnknown, "", 2, 1)
	var ok bool
	requireSubscriber(t, admin.QueryRow(ctx, `SELECT NOT EXISTS(SELECT FROM app.inbox)
		AND NOT EXISTS(SELECT FROM app.audit_entry) AND NOT EXISTS(SELECT FROM app.inbox_quarantine)`).Scan(&ok))
	if !ok {
		t.Fatal("failed commit left a local effect")
	}
	receive("", "+ACK", 3, 0)
	send(samples["conflict"], 2)
	receive("uncommitted quarantine", "-NAK {", 4, 1)
	receive("", "+TERM", 5, 0)
	requireSubscriber(t, admin.QueryRow(ctx, `SELECT (SELECT count(*)=1 FROM app.inbox)
		AND (SELECT count(*)=1 FROM app.audit_entry)
		AND (SELECT count(*)=1 FROM app.inbox_quarantine WHERE stream_sequence=2 AND failure_code='conflict')`).Scan(&ok))
	if !ok {
		t.Fatal("expected one effect and one quarantined conflict")
	}
}
