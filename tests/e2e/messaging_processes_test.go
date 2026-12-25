//go:build integration

package e2e_test

import (
	"encoding/json/v2"
	"os"
	"sync"
	"syscall"
	"testing"
	"time"
	"uuid"

	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/probe"
)

func TestMessagingProcesses(t *testing.T) {
	l := newLab(t)
	ctx := t.Context()
	var wg sync.WaitGroup
	t.Cleanup(wg.Wait)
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
	accepted(key, request(ctx, addr, key, draftBody))

	l.peer.stop(t)
	second := uuid.New().String()
	request(ctx, addr, second, draftBody).expect(t, 503, "dependency_unavailable")
	hold := t.TempDir() + "/hold"
	peer := l.start(t, "catalog", map[string]string{"CATALOG_ADDR": l.catalog, "CATALOG_CALLS": l.calls, "CATALOG_HOLD": hold})
	peer.listening(t, l.catalog)
	await(t, "Orders to reconnect to Catalog", func() bool {
		r := request(ctx, addr, second, draftBody)
		if r.status == 503 && r.err == nil {
			return false
		}
		accepted(second, r)
		return true
	})

	check(t, os.WriteFile(hold, nil, 0o600))
	t.Cleanup(func() { _ = os.Remove(hold) })
	before, err := os.Stat(l.calls)
	check(t, err)
	third := uuid.New().String()
	result := make(chan reply, 1)
	wg.Go(func() { result <- request(ctx, addr, third, draftBody) })
	await(t, "in-flight Catalog lookup", func() bool {
		calls, err := os.Stat(l.calls)
		check(t, err)
		return calls.Size() > before.Size()
	})
	check(t, api.cmd.Process.Signal(syscall.SIGTERM))
	api.await(t, `"phase":"stopping"`)
	check(t, os.Remove(hold))
	accepted(third, <-result)
	check(t, api.wait(t))
	probe.WaitClosed(t, addr, 2*time.Second)
	peer.stop(t)

	orders := l.admin(t, "orders")
	assertSQL(t, orders, "SELECT count(*)=3 AND count(DISTINCT draft_id)=3 FROM app.draft_request")
	relay := l.startRelay(t, nil)
	await(t, "all accepted publications", func() bool {
		relay.running(t)
		return verified(t, orders, "SELECT count(*)=3 FROM app.river_job WHERE queue='publish' AND state='completed'")
	})
	relay.stop(t)
	stream, err := l.connect(t, broker.Recovery).JS.Stream(ctx, "ORDERS")
	check(t, err)
	if stream.CachedInfo().State.Msgs != 3 {
		t.Fatal("expected one publication per accepted draft")
	}
	sub, err := stream.Consumer(ctx, auditDurable)
	check(t, err)
	audit := l.start(t, "audit", nil, "-f", l.auditConfig(t, l.pg.Config("audit_worker"), broker.Subscriber))
	acknowledged(t, sub, 3)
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
	assertSQL(t, db, `SELECT pass_count=1 AND through_sequence=3 AND completed_at IS NOT NULL
		AND cardinality(pending_sequences)=0 AND NOT EXISTS(TABLE app.inbox_quarantine)
		FROM app.inbox_subscription WHERE logical_consumer=$1 AND stream_generation='g1'`, auditName)
}
