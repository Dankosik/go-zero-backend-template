//go:build integration

package e2e_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/probe"
)

const (
	key     = "30000000-0000-4000-8000-000000000001"
	nextKey = "30000000-0000-4000-8000-000000000002"
)

func execSQL(t *testing.T, db *pgx.Conn, sql string) {
	t.Helper()
	_, err := db.Exec(t.Context(), sql)
	check(t, err)
}

func verified(t *testing.T, db *pgx.Conn, sql string, args ...any) bool {
	t.Helper()
	var ok bool
	check(t, db.QueryRow(t.Context(), sql, args...).Scan(&ok))
	return ok
}

func assertSQL(t *testing.T, db *pgx.Conn, sql string, args ...any) {
	t.Helper()
	if !verified(t, db, sql, args...) {
		t.Fatalf("database observation failed: %s", sql)
	}
}

func barrier(t *testing.T, db *pgx.Conn, table string, commit bool) func() {
	t.Helper()
	mode := ""
	if commit {
		mode = " DEFERRABLE INITIALLY DEFERRED"
	}
	execSQL(t, db, `SELECT pg_advisory_lock(711);
 CREATE FUNCTION app.hold_insert() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
    PERFORM set_config('lock_timeout','2s',true);
    PERFORM pg_advisory_xact_lock(711);
    RETURN NEW;
 END;
 $$;
 CREATE CONSTRAINT TRIGGER hold_insert AFTER INSERT ON app.`+table+mode+` FOR EACH ROW EXECUTE FUNCTION app.hold_insert();`)
	var once sync.Once
	drop := func(ctx context.Context) error {
		var unlocked bool
		if err := db.QueryRow(ctx, "SELECT pg_advisory_unlock(711)").Scan(&unlocked); err != nil {
			return err
		}
		if !unlocked {
			return errors.New("advisory lock 711 was not held")
		}
		_, err := db.Exec(ctx, "DROP TRIGGER IF EXISTS hold_insert ON app."+table+"; DROP FUNCTION IF EXISTS app.hold_insert()")
		return err
	}
	release := func() {
		t.Helper()
		once.Do(func() {
			cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
			defer cancel()
			if err := drop(cleanCtx); err != nil && !t.Failed() {
				t.Fatal(err)
			}
		})
	}
	t.Cleanup(release)
	return release
}

func blocked(t *testing.T, db *pgx.Conn, login string, commit bool) {
	t.Helper()
	await(t, login+" transaction at barrier", func() bool {
		return verified(t, db, `SELECT EXISTS (SELECT FROM pg_stat_activity WHERE usename=$1 AND state='active'
   AND (lower(query)='commit')=$2 AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))`, login, commit)
	})
}

func (l *lab) offlineDraft(t *testing.T) outbox.PublishEventV1 {
	t.Helper()
	ctx := t.Context()
	db := l.admin(t, "orders")
	var reqWG sync.WaitGroup
	t.Cleanup(reqWG.Wait)
	gate := l.pg.Gate(t, "orders_app")
	first, _ := l.startOrders(t, gate.Config, nil)
	other, replica := l.startOrders(t, l.pg.Config("orders_app"), nil)
	missing := probe.Get(ctx, "http://"+first+"/missing?secret="+probe.Marker, 4096)
	if missing.Err != nil || missing.Status != 404 {
		t.Fatal("expected sanitized 404 response")
	}
	execSQL(t, db, `ALTER TABLE app.river_job ADD CONSTRAINT block_publication CHECK (kind <> 'publish_event_v1') NOT VALID`)
	var dropConstraintOnce sync.Once
	t.Cleanup(func() {
		dropConstraintOnce.Do(func() {
			cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
			defer cancel()
			_, _ = db.Exec(cleanCtx, "ALTER TABLE app.river_job DROP CONSTRAINT IF EXISTS block_publication")
		})
	})
	request(ctx, other, key, draftBody).expect(t, 503, "unavailable")
	assertSQL(t, db, `SELECT NOT EXISTS(TABLE app.order_draft) AND NOT EXISTS(TABLE app.draft_request) AND NOT EXISTS(TABLE app.river_job)`)
	dropConstraintOnce.Do(func() {
		execSQL(t, db, "ALTER TABLE app.river_job DROP CONSTRAINT block_publication")
	})

	release := barrier(t, db, "draft_request", true)
	lost, repeat := make(chan reply, 1), make(chan reply, 1)
	reqWG.Go(func() { lost <- request(ctx, first, key, draftBody) })
	blocked(t, db, "orders_app", true)
	reqWG.Go(func() { repeat <- request(ctx, other, key, draftBody) })
	await(t, "replicas racing for the same key", func() bool {
		return verified(t, db, `SELECT count(*)=2 FROM pg_stat_activity WHERE usename='orders_app' AND state='active' AND wait_event_type='Lock'`)
	})
	gate.Hold()
	release()
	gate.Wait(t)
	observer := l.admin(t, "orders")
	const singleDecision = `SELECT (SELECT count(*)=1 FROM app.order_draft) AND (SELECT count(*)=1 FROM app.draft_request)
    AND (SELECT count(*)=2 FROM app.river_job)
    AND (SELECT count(*)=1 FROM app.river_job WHERE kind='publish_event_v1' AND queue='publish' AND state='available')
    AND (SELECT count(*)=1 FROM app.river_job r JOIN app.order_draft d ON r.args->>'draft_id'=d.draft_id::text
      WHERE kind='order_draft_expiry_v1' AND state='scheduled' AND scheduled_at=d.expires_at)`
	assertSQL(t, observer, singleDecision)
	gate.Drop()
	unknown := <-lost
	unknown.expect(t, 500, "outcome_unknown")
	accepted := <-repeat
	accepted.expect(t, 201, "draftId")
	var job outbox.PublishEventV1
	check(t, observer.QueryRow(ctx, `SELECT j.args FROM app.river_job j JOIN app.draft_request r ON j.id=r.publication_job_id
    AND r.event_id::text=j.args->>'event_id' WHERE r.idempotency_key=$1 AND r.response=$2::jsonb`, key, accepted.body).Scan(&job))
	if len(unknown.traceparent) != 55 || strings.Contains(unknown.traceparent, untrustedTrace) || job.ApprovedTraceparent != unknown.traceparent {
		t.Fatal("publication lost the initiating HTTP trace or trusted a caller trace")
	}
	assertSQL(t, observer, `SELECT position($1 in args::text)=0 AND position($2 in args::text)=0 FROM app.river_job WHERE queue='publish'`, probe.Marker, buyer)
	calls, err := os.ReadFile(l.calls)
	check(t, err)
	changed := strings.Replace(draftBody, `"quantity":1`, `"quantity":2`, 1)
	request(ctx, other, key, changed).expect(t, 422, "idempotency_payload_mismatch")
	request(ctx, other, key, draftBody).expect(t, 201, accepted.body)
	l.peer.stop(t)
	replica.stop(t)
	grant := t.TempDir() + "/grant"
	check(t, os.WriteFile(grant, []byte("allow"), 0o600))
	other, _ = l.startOrders(t, l.pg.Config("orders_app"), map[string]string{"ORDERS_ACCESS_FILE": grant})
	ready := probe.Get(ctx, "http://"+other+"/readyz", 4096)
	if ready.Err != nil || ready.Status != 200 {
		t.Fatal("Orders lost replay readiness when Catalog stopped")
	}
	denied := requestAs(ctx, other, key, draftBody, probe.Marker)
	denied.expect(t, 401, "unauthorized")
	if strings.Contains(denied.body, "draftId") {
		t.Fatal("unauthorized caller received saved draft details")
	}
	request(ctx, other, key, draftBody).expect(t, 201, accepted.body)
	check(t, os.Remove(grant))
	revoked := request(ctx, other, key, draftBody)
	revoked.expect(t, 403, "forbidden")
	absent := request(ctx, other, nextKey, draftBody)
	absent.expect(t, 403, "forbidden")
	if revoked.body != absent.body || strings.Contains(revoked.body, "draftId") {
		t.Fatal("missing grant disclosed a saved draft")
	}
	check(t, os.WriteFile(grant, []byte("allow"), 0o600))
	replayed := request(ctx, other, key, draftBody)
	replayed.expect(t, 201, "draftId")
	if replayed.body != accepted.body {
		t.Fatal("offline replay changed the saved response")
	}
	after, err := os.ReadFile(l.calls)
	check(t, err)
	if len(calls) == 0 || !bytes.Equal(calls, after) {
		t.Fatal("replay or conflict reached Catalog")
	}
	started := time.Now()
	request(ctx, other, nextKey, changed).expect(t, 503, "dependency_unavailable")
	if time.Since(started) > 2*time.Second {
		t.Fatal("Catalog outage escaped request budget")
	}
	assertSQL(t, observer, singleDecision)
	return job
}

func (l *lab) connect(t *testing.T, role string) *jetstream.Client {
	t.Helper()
	c, err := jetstream.Open(t.Context(), l.broker.Config(role))
	check(t, err)
	t.Cleanup(c.Conn.Close)
	return c
}

func original(t *testing.T, stream js.Stream, seq uint64, job outbox.PublishEventV1) *js.RawStreamMsg {
	t.Helper()
	entry, err := stream.GetMsg(t.Context(), seq)
	check(t, err)
	if job.Destination != "ORDERS" || entry.Subject != "orders.drafted.v1" || entry.Header.Get("ce-id") != job.EventID ||
		base64.StdEncoding.EncodeToString(entry.Data) != job.PayloadBase64 {
		t.Fatal("stream record differs from accepted publication")
	}
	for k, v := range job.ImmutableAttributes {
		if !slices.Equal(entry.Header[k], v) {
			t.Fatalf("changed immutable attribute %s", k)
		}
	}
	return entry
}

func firstDeliveryTrace(t *testing.T, audit *process, request, published string) {
	t.Helper()
	parent, send := strings.Split(request, "-"), strings.Split(published, "-")
	if len(parent) != 4 || len(send) != 4 || send[1] != parent[1] || len(send[2]) != 16 || send[2] == parent[2] {
		t.Fatal("expected a fresh publication span in the original trace")
	}
	for line := range strings.Lines(audit.output(t)) {
		var entry struct {
			Content string `json:"content"`
			Trace   string `json:"trace"`
			Span    string `json:"span"`
		}
		if json.Unmarshal([]byte(line), &entry) == nil && entry.Content == "inbox_received" && entry.Trace == send[1] &&
			len(entry.Span) == 16 && entry.Span != send[2] && entry.Span != parent[2] {
			return
		}
	}
	t.Fatal("first Audit delivery lost the publication trace or reused a span")
}

func (l *lab) confirmedRetry(t *testing.T, job outbox.PublishEventV1) (js.Stream, uint64) {
	t.Helper()
	marker := t.TempDir() + "/puback"
	l.broker.Restart(t)
	stream, err := l.connect(t, broker.Recovery).JS.Stream(t.Context(), "ORDERS")
	check(t, err)
	relay := l.startRelay(t, map[string]string{"RELAY_PUBACK_FILE": marker})
	await(t, "relay paused after PubAck", func() bool {
		relay.running(t)
		_, err := os.Stat(marker)
		return err == nil
	})
	relay.kill(t)
	original(t, stream, 1, job)
	db := l.admin(t, "orders")
	assertSQL(t, db, `SELECT state='running' AND attempt=1 AND finalized_at IS NULL FROM app.river_job WHERE queue='publish'`)
	execSQL(t, db, `UPDATE app.river_job SET attempted_at=now()-interval '2 minutes' WHERE state='running'`)
	restarted := l.startRelay(t, nil)
	await(t, "replacement relay to acquire leadership", func() bool {
		restarted.running(t)
		return verified(t, db, `SELECT EXISTS(SELECT FROM app.river_leader l,app.river_job j
    WHERE j.queue='publish' AND l.leader_id<>j.attempted_by[1])`)
	})
	await(t, "River rescue and confirmed completion", func() bool {
		restarted.running(t)
		return verified(t, db, `SELECT state='completed' AND attempt=2 AND finalized_at IS NOT NULL AND
    metadata->'publication'->>'stream'='ORDERS' FROM app.river_job WHERE queue='publish'`)
	})
	restarted.stop(t)
	var seq uint64
	check(t, db.QueryRow(t.Context(), `SELECT (metadata->'publication'->>'sequence')::bigint FROM app.river_job WHERE queue='publish'`).Scan(&seq))
	original(t, stream, seq, job)
	return stream, seq
}

func acknowledged(t *testing.T, sub js.Consumer, seq uint64) {
	t.Helper()
	await(t, "confirmed durable acknowledgement", func() bool {
		info, err := sub.Info(t.Context())
		check(t, err)
		return info.NumAckPending == 0 && info.NumPending == 0 && info.AckFloor.Stream >= seq
	})
}

func TestMessagingDraftDelivery(t *testing.T) {
	t.Parallel()
	l := newLab(t)
	l.broker.Stop(t)
	job := l.offlineDraft(t)
	stream, seq := l.confirmedRetry(t, job)
	db := l.admin(t, "audit")
	execSQL(t, db, `CREATE SEQUENCE app.mutations;
 GRANT USAGE ON SEQUENCE app.mutations TO audit_worker;
 CREATE FUNCTION app.observe_insert() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
   PERFORM nextval('app.mutations');
   RETURN NEW;
 END;
 $$;
 CREATE TRIGGER observe_insert BEFORE INSERT ON app.audit_entry FOR EACH ROW EXECUTE FUNCTION app.observe_insert();`)
	sub, err := stream.Consumer(t.Context(), auditDurable)
	check(t, err)
	release := barrier(t, db, "audit_entry", true)
	gate := l.pg.Gate(t, "audit_worker")
	audit := l.start(t, "audit", nil, "-f", l.auditConfig(t, gate.Config, broker.Subscriber))
	blocked(t, db, "audit_worker", true)
	gate.Hold()
	release()
	gate.Wait(t)
	observer := l.admin(t, "audit")
	const singleEffect = `SELECT (SELECT count(*)=1 FROM app.inbox) AND (SELECT count(*)=1 FROM app.audit_entry)
  AND (SELECT last_value=1 AND is_called FROM app.mutations)
  AND EXISTS(SELECT FROM app.audit_entry e JOIN app.inbox i USING(logical_consumer,event_id)
   WHERE i.event_id=$1 AND i.logical_consumer=$2 AND i.stream_sequence=1 AND e.quantity=1 AND e.amount_minor=100 AND e.currency='USD')`
	assertSQL(t, observer, singleEffect, job.EventID, auditName)
	audit.kill(t)
	firstDeliveryTrace(t, audit, job.ApprovedTraceparent, original(t, stream, 1, job).Header.Get("traceparent"))
	info, err := sub.Info(t.Context())
	check(t, err)
	if info.NumAckPending != 1 || info.AckFloor.Consumer != 0 {
		t.Fatal("delivery ACK preceded committed outcome reaching Audit")
	}
	gate.Drop()
	resumed := l.start(t, "audit", nil, "-f", l.auditConfig(t, l.pg.Config("audit_worker"), broker.Subscriber))
	resumed.await(t, "inbox_redelivery")
	acknowledged(t, sub, seq)
	entry := original(t, stream, seq, job)
	await(t, "deduplication window to expire", func() bool { return time.Since(entry.Time) > stream.CachedInfo().Config.Duplicates })
	ack, err := l.connect(t, broker.Publisher).Publish(t.Context(), "ORDERS", &nats.Msg{Subject: entry.Subject, Header: entry.Header, Data: entry.Data})
	check(t, err)
	if ack.Duplicate || ack.Sequence <= seq {
		t.Fatal("repeat publication did not create an independent sequence")
	}
	acknowledged(t, sub, ack.Sequence)
	resumed.stop(t)
	assertSQL(t, observer, singleEffect, job.EventID, auditName)
	second := l.start(t, "audit", nil, "-f", l.auditConfig(t, l.pg.Config("audit_worker"), broker.Secondary))
	peer, err := l.connect(t, broker.Provisioner).JS.Consumer(t.Context(), "ORDERS", "SECOND_ORDER_DRAFTED")
	check(t, err)
	acknowledged(t, peer, ack.Sequence)
	second.stop(t)
	assertSQL(t, observer, `SELECT count(*)=2 AND count(DISTINCT logical_consumer)=2 AND count(DISTINCT draft_id)=1
   AND (SELECT last_value=2 FROM app.mutations) AND NOT EXISTS(TABLE app.inbox_quarantine)
   FROM app.audit_entry WHERE event_id=$1`, job.EventID)
	l.broker.Stop(t)
	l.pg.Stop(t)
	standalone(t.Context(), l.startStandalone(t)).expect(t, 200, `"result":10`)
}
