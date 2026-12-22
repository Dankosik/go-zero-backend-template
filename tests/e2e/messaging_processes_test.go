//go:build integration

package e2e_test

import (
	"encoding/json/v2"
	"os"
	"syscall"
	"testing"
	"time"

	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/probe"

	"github.com/google/uuid"
)

func TestMessagingProcesses(t *testing.T) {
	t.Parallel()
	l := newLab(t)
	ctx := t.Context()
	t.Run("startup refusals", func(t *testing.T) {
		dir := t.TempDir()
		invalid := config(t, map[string]any{
			"Profile": "local", "ListenOn": "0.0.0.0:8080", "TimeoutMillis": 1000, "MaxBytes": 4096, "MaxConcurrent": 32,
		})
		for _, name := range []string{"catalog", "orders", "orders-worker", "audit", "audit-reconcile"} {
			for _, file := range []string{dir + "/missing.yaml", dir, invalid} {
				p := l.start(t, name, nil, "-f", file)
				if p.wait(t) == nil || p.cmd.ProcessState.ExitCode() != 1 || p.output(t) == "" {
					t.Fatalf("%s failed to reject configuration %q with a diagnostic and exit 1", name, file)
				}
			}
		}
	})
	addr, api := l.startOrders(t, l.pg.Config("orders_app"), nil)
	drafts := map[string]string{}
	accepted := func(id string, r reply) {
		t.Helper()
		r.expect(t, 201, "draftId")
		var draft struct {
			ID     string `json:"draftId"`
			Status string `json:"status"`
			Amount int    `json:"amountMinor"`
		}
		check(t, json.Unmarshal([]byte(r.body), &draft))
		if draft.ID == "" || draft.Status != "draft" || draft.Amount != 100 {
			t.Fatalf("unexpected draft for %s", id)
		}
		drafts[id] = draft.ID
	}
	first := request(ctx, addr, key, draftBody)
	accepted(key, first)
	accepted(nextKey, request(ctx, addr, nextKey, draftBody))

	l.peer.stop(t)
	request(ctx, addr, key, draftBody).expect(t, 201, first.body)
	third := uuid.NewString()
	request(ctx, addr, third, draftBody).expect(t, 503, "dependency_unavailable")
	hold := t.TempDir() + "/hold"
	peer := l.start(t, "catalog", map[string]string{"CATALOG_ADDR": l.catalog, "CATALOG_CALLS": l.calls, "CATALOG_HOLD": hold})
	peer.listening(t, l.catalog)
	await(t, "Orders to reconnect to Catalog", func() bool {
		r := request(ctx, addr, third, draftBody)
		if r.status == 503 && r.err == nil {
			return false
		}
		accepted(third, r)
		return true
	})

	check(t, os.WriteFile(hold, nil, 0600))
	before, err := os.Stat(l.calls)
	check(t, err)
	fourth := uuid.NewString()
	result := make(chan reply, 1)
	go func() { result <- request(ctx, addr, fourth, draftBody) }()
	await(t, "in-flight Catalog lookup", func() bool {
		calls, err := os.Stat(l.calls)
		check(t, err)
		return calls.Size() > before.Size()
	})
	check(t, api.cmd.Process.Signal(syscall.SIGTERM))
	api.await(t, "Got signal")
	if ready := probe.Get(ctx, "http://"+addr+"/readyz", 4096); ready.Err != nil || ready.Status != 503 {
		t.Fatal("Orders remained ready during drain")
	}
	request(ctx, addr, key, draftBody).expect(t, 503, "unavailable")
	check(t, os.Remove(hold))
	accepted(fourth, <-result)
	check(t, api.wait(t))
	probe.WaitClosed(t, addr, 2*time.Second)
	peer.stop(t)

	orders := l.admin(t, "orders")
	assertSQL(t, orders, "SELECT count(*)=4 AND count(DISTINCT draft_id)=4 FROM app.draft_request")
	relay := l.startRelay(t, nil)
	await(t, "all accepted publications", func() bool {
		relay.running(t)
		return verified(t, orders, "SELECT count(*)=4 FROM app.river_job WHERE queue='publish' AND state='completed'")
	})
	relay.stop(t)
	stream, err := l.connect(t, broker.Recovery).JS.Stream(ctx, "ORDERS")
	check(t, err)
	if stream.CachedInfo().State.Msgs != 4 {
		t.Fatal("expected one publication per accepted draft")
	}
	sub, err := stream.Consumer(ctx, auditDurable)
	check(t, err)
	audit := l.start(t, "audit", nil, "-f", l.auditConfig(t, l.pg.Config("audit_worker"), broker.Subscriber))
	acknowledged(t, sub, 4)
	audit.stop(t)
	db := l.admin(t, "audit")
	for id, draft := range drafts {
		var job outbox.PublishEventV1
		var seq uint64
		check(t, orders.QueryRow(ctx, `SELECT j.args,(j.metadata->'publication'->>'sequence')::bigint
			FROM app.draft_request r JOIN app.river_job j ON j.id=r.publication_job_id
			WHERE r.idempotency_key=$1 AND r.draft_id=$2 AND r.event_id::text=j.args->>'event_id'
			  AND j.state='completed'`, id, draft).Scan(&job, &seq))
		original(t, stream, seq, job)
		assertSQL(t, db, `SELECT count(*)=1 FROM app.inbox i JOIN app.audit_entry e USING(logical_consumer,event_id)
			WHERE i.logical_consumer=$1 AND i.event_id=$2 AND i.stream_sequence=$3 AND e.draft_id=$4
			  AND e.amount_minor=100 AND e.currency='USD' AND e.offer_revision=7`, auditName, job.EventID, seq, draft)
	}
	reconcile := l.start(t, "audit-reconcile", nil, "-f", l.auditConfig(t, l.pg.Config("audit_worker"), broker.Recovery),
		"-init", "-start", "1", "-window", "0")
	if err := reconcile.wait(t); err != nil {
		t.Fatalf("reconcile accepted drafts: %v\n%s", err, reconcile.output(t))
	}
	assertSQL(t, db, `SELECT pass_count=1 AND through_sequence=4 AND completed_at IS NOT NULL
		AND cardinality(pending_sequences)=0 AND NOT EXISTS(TABLE app.inbox_quarantine)
		FROM app.inbox_subscription WHERE logical_consumer=$1 AND stream_generation='g1'`, auditName)
}
