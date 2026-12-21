//go:build messaging

package resilience_test

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox"
	"example.com/backend/tests/adoption/testdata/messaging/services/audit/rehearsal"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestInboxCommitSignals(t *testing.T) {
	ctx := t.Context()
	db := pgtest.Start(t)
	db.Provision(t, messagingOwners, "audit", "worker")
	admin, err := pgx.Connect(ctx, db.AdminDSN("audit"))
	restoreCheck(t, err)
	defer admin.Close(ctx)
	_, err = admin.Exec(ctx, `CREATE FUNCTION app.reject_commit() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			RAISE EXCEPTION USING ERRCODE=current_setting('test.sqlstate');
		END $$;
		CREATE CONSTRAINT TRIGGER reject_commit AFTER INSERT ON app.audit_entry
		DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
		WHEN (current_setting('test.sqlstate', true) <> '') EXECUTE FUNCTION app.reject_commit()`)
	restoreCheck(t, err)
	pool := recoveryPool(t, db, "audit_worker")
	runner, err := inbox.NewSubscriber(ctx, pool)
	restoreCheck(t, err)
	b := startIsolatedBroker(t, 1)
	stream := b.provision(t, draftStream, draftSubject)
	sub, err := stream.CreateConsumer(ctx, js.ConsumerConfig{
		Durable: auditDurable, FilterSubject: draftSubject, AckPolicy: js.AckExplicitPolicy,
		AckWait: 3 * time.Second, MaxDeliver: 3, MaxAckPending: 1,
		MaxRequestExpires: time.Second, MaxRequestMaxBytes: 131072,
	})
	restoreCheck(t, err)
	signals, err := b.Conn().SubscribeSync("$JS.ACK." + draftStream + "." + auditDurable + ".>")
	restoreCheck(t, err)
	var samples map[string]event.Message
	raw, err := os.ReadFile("../compatibility/events/drafted.json")
	restoreCheck(t, err)
	restoreCheck(t, json.Unmarshal(raw, &samples))
	send := func(name string) {
		t.Helper()
		m := samples[name]
		ack, err := b.PublishMsg(ctx, &nats.Msg{Subject: m.Subject, Header: m.Header, Data: m.Data})
		restoreCheck(t, err)
		if ack.Duplicate {
			t.Fatal("event was not delivered to the subscriber")
		}
	}
	receive := func(code, want string, attempts uint64, pending int) {
		t.Helper()
		run, stop := context.WithTimeout(ctx, 7*time.Second)
		defer stop()
		err := runner.Run(run, sub, auditSubscriber, "g1", func(work context.Context, tx pgx.Tx, d inbox.Delivery) error {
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
		restoreCheck(t, err)
		if want != "" {
			got, err := signals.NextMsg(time.Second)
			restoreCheck(t, err)
			if !strings.HasPrefix(string(got.Data), want) {
				t.Fatalf("commit %q: got %q, want %q", code, got.Data, want)
			}
		}
		awaitRecovery(t, "durable state after "+want, func() bool {
			info, err := sub.Info(ctx)
			restoreCheck(t, err)
			if info.Delivered.Consumer != attempts {
				t.Fatalf("commit %q: got %d attempts, want %d", code, info.Delivered.Consumer, attempts)
			}
			return info.NumAckPending == pending
		})
		n, _, err := signals.Pending()
		restoreCheck(t, err)
		if n != 0 {
			t.Fatalf("commit %q: %d unexpected broker signals", code, n)
		}
	}
	send("legacy")
	receive("40001", "-NAK {", 1, 1)
	receive("40003", "", 2, 1)
	var ok bool
	restoreCheck(t, admin.QueryRow(ctx, `SELECT NOT EXISTS(SELECT FROM app.inbox)
		AND NOT EXISTS(SELECT FROM app.audit_entry) AND NOT EXISTS(SELECT FROM app.inbox_quarantine)`).Scan(&ok))
	if !ok {
		t.Fatal("failed commit left a local effect")
	}
	receive("", "+ACK", 3, 0)
	send("conflict")
	receive("uncommitted quarantine", "-NAK {", 4, 1)
	receive("", "+TERM", 5, 0)
	restoreCheck(t, admin.QueryRow(ctx, `SELECT (SELECT count(*)=1 FROM app.inbox)
		AND (SELECT count(*)=1 FROM app.audit_entry)
		AND (SELECT count(*)=1 FROM app.inbox_quarantine WHERE stream_sequence=2 AND failure_code='conflict')`).Scan(&ok))
	if !ok {
		t.Fatal("expected one effect and one quarantined conflict")
	}
}
