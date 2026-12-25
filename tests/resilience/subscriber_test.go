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

	"example.com/backend/examples/messaging/audit/integration"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/tests/fixtures/broker"
)

func TestInboxCommitSignals(t *testing.T) {
	h := newHistory(t)
	ctx := h.ctx
	admin, err := pgx.Connect(ctx, h.owner.AdminDSN("audit"))
	requireHistory(t, err)
	defer admin.Close(ctx)
	_, err = admin.Exec(ctx, `CREATE FUNCTION app.reject_commit() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			RAISE EXCEPTION USING ERRCODE=current_setting('test.sqlstate');
		END $$;
		CREATE CONSTRAINT TRIGGER reject_commit AFTER INSERT ON app.audit_entry
		DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
		WHEN (current_setting('test.sqlstate', true) <> '') EXECUTE FUNCTION app.reject_commit()`)
	requireHistory(t, err)
	runner, err := inbox.NewSubscriber(ctx, h.pool)
	requireHistory(t, err)
	sub, err := h.subscriber.JS.Consumer(ctx, h.sub.Stream, h.sub.Durable)
	requireHistory(t, err)
	observer, err := jetstream.Open(ctx, h.server.Config(broker.AuditObserver))
	requireHistory(t, err)
	defer observer.Conn.Close()
	signals, err := observer.Conn.SubscribeSync("$JS.ACK." + h.sub.Stream + "." + h.sub.Durable + ".>")
	requireHistory(t, err)
	requireHistory(t, observer.Conn.FlushWithContext(ctx))
	var samples map[string]event.Message
	raw, err := os.ReadFile("../compatibility/events/drafted.json")
	requireHistory(t, err)
	requireHistory(t, json.Unmarshal(raw, &samples))
	receive := func(code, want string, attempts uint64, pending int) {
		t.Helper()
		run, stop := context.WithTimeout(ctx, 7*time.Second)
		defer stop()
		err := runner.Run(run, sub, h.sub.LogicalConsumer, h.sub.Generation, func(work context.Context, tx pgx.Tx, d inbox.Delivery) error {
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
		requireHistory(t, err)
		if want != "" {
			got, err := signals.NextMsg(time.Second)
			requireHistory(t, err)
			if !strings.HasPrefix(string(got.Data), want) {
				t.Fatalf("commit %q: got %q, want %q", code, got.Data, want)
			}
		}
		waitingPending := errors.New("waiting for consumer ack pending count")
		_, err = backoff.Retry(ctx, func() (struct{}, error) {
			info, err := sub.Info(ctx)
			if err != nil {
				return struct{}{}, backoff.Permanent(err)
			}
			if info.Delivered.Consumer != attempts {
				return struct{}{}, backoff.Permanent(fmt.Errorf("commit %q: got %d attempts, want %d", code, info.Delivered.Consumer, attempts))
			}
			if info.NumAckPending == pending {
				return struct{}{}, nil
			}
			return struct{}{}, waitingPending
		}, backoff.WithBackOff(backoff.NewConstantBackOff(20*time.Millisecond)), backoff.WithMaxElapsedTime(0))
		requireHistory(t, err)
		requireHistory(t, observer.Conn.FlushWithContext(ctx))
		n, _, err := signals.Pending()
		requireHistory(t, err)
		if n != 0 {
			t.Fatalf("commit %q: %d unexpected broker signals", code, n)
		}
	}
	h.send(t, samples["legacy"], 1)
	receive(pgerrcode.SerializationFailure, "-NAK {", 1, 1)
	receive(pgerrcode.StatementCompletionUnknown, "", 2, 1)
	var ok bool
	requireHistory(t, admin.QueryRow(ctx, `SELECT NOT EXISTS(SELECT FROM app.inbox)
		AND NOT EXISTS(SELECT FROM app.audit_entry) AND NOT EXISTS(SELECT FROM app.inbox_quarantine)`).Scan(&ok))
	if !ok {
		t.Fatal("failed commit left a local effect")
	}
	receive("", "+ACK", 3, 0)
	h.send(t, samples["conflict"], 2)
	receive("uncommitted quarantine", "-NAK {", 4, 1)
	receive("", "+TERM", 5, 0)
	requireHistory(t, admin.QueryRow(ctx, `SELECT (SELECT count(*)=1 FROM app.inbox)
		AND (SELECT count(*)=1 FROM app.audit_entry)
		AND (SELECT count(*)=1 FROM app.inbox_quarantine WHERE stream_sequence=2 AND failure_code='conflict')`).Scan(&ok))
	if !ok {
		t.Fatal("expected one effect and one quarantined conflict")
	}
}
