//go:build integration

package resilience_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/examples/messaging/audit/integration"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/inbox/reconcile"
	"example.com/backend/internal/platform/inbox/redrive"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
)

type history struct {
	ctx                                    context.Context
	owner                                  *pgtest.Cluster
	pool                                   *pgxpool.Pool
	server                                 *broker.Server
	recovery, publisher, subscriber, admin *jetstream.Client
	sub                                    reconcile.Subscription
}

func requireHistory(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func loadDrafted(t *testing.T) map[string]event.Message {
	t.Helper()
	var messages map[string]event.Message
	raw, err := os.ReadFile("../compatibility/events/drafted.json")
	requireHistory(t, err)
	requireHistory(t, json.Unmarshal(raw, &messages))
	return messages
}

func (h history) assertSQL(t *testing.T, msg, query string, args ...any) {
	t.Helper()
	var ok bool
	requireHistory(t, h.pool.QueryRow(h.ctx, query, args...).Scan(&ok))
	if !ok {
		t.Fatal(msg)
	}
}

func (h history) captureExhausted(t *testing.T, seq uint64, m event.Message) {
	t.Helper()
	d := inbox.Delivery{
		LogicalConsumer: h.sub.LogicalConsumer, Stream: h.sub.Stream,
		Generation: h.sub.Generation, Sequence: seq, Message: m,
	}
	requireHistory(t, inbox.Transact(h.ctx, h.pool, func(tx pgx.Tx) error {
		return inbox.CaptureTx(h.ctx, tx, d, inbox.Exhausted)
	}))
}

func (h history) recreateStream(t *testing.T, cfg js.StreamConfig, count uint64) {
	t.Helper()
	requireHistory(t, h.admin.JS.DeleteStream(h.ctx, h.sub.Stream))
	_, err := h.admin.JS.CreateStream(h.ctx, cfg)
	requireHistory(t, err)
	for seq := uint64(1); seq <= count; seq++ {
		h.publish(t, h.sub.Filter, seq)
	}
}

func newHistory(t *testing.T) history {
	t.Helper()
	owner := pgtest.Start(t)
	owner.Provision(t, "../../examples/messaging/audit", "audit", "worker")
	pool, err := pgxpool.New(t.Context(), owner.DSN("audit_worker"))
	requireHistory(t, err)
	t.Cleanup(pool.Close)
	server := broker.StartProjection(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	t.Cleanup(cancel)
	connect := func(role string) *jetstream.Client {
		c, err := jetstream.Open(ctx, server.Config(role))
		requireHistory(t, err)
		t.Cleanup(c.Conn.Close)
		return c
	}
	return history{
		ctx: ctx, owner: owner, pool: pool, server: server,
		admin: connect(broker.Provisioner), subscriber: connect(broker.Subscriber),
		recovery: connect(broker.Recovery), publisher: connect(broker.Publisher),
		sub: reconcile.Subscription{
			LogicalConsumer: "audit.order_drafted", Stream: "ORDERS",
			Generation: "g1", Filter: "orders.drafted.v1", Durable: "AUDIT_ORDER_DRAFTED",
		},
	}
}

func (h history) command(t *testing.T) func(...string) reconcile.Report {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "reconcile")
	config := filepath.Join(dir, "recovery.json")
	cfg, err := json.Marshal(map[string]any{
		"Postgres": h.owner.Config("audit_worker"), "JetStream": h.server.Config(broker.Recovery),
		"LogicalConsumer": h.sub.LogicalConsumer, "Generation": h.sub.Generation, "Durable": h.sub.Durable,
	})
	requireHistory(t, err)
	requireHistory(t, os.WriteFile(config, cfg, 0o600))
	build := exec.CommandContext(h.ctx, "go", "build", "-o", path, "../../examples/messaging/audit/cmd/audit-reconcile")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build audit-reconcile: %v %s", err, out)
	}
	return func(args ...string) reconcile.Report {
		t.Helper()
		out, err := exec.CommandContext(h.ctx, path, append([]string{"-f", config}, args...)...).CombinedOutput()
		if err != nil {
			t.Fatalf("audit-reconcile: %v %s", err, out)
		}
		var report reconcile.Report
		requireHistory(t, json.Unmarshal(out, &report))
		return report
	}
}

func fetchDelivery(t *testing.T, c js.Consumer, seq, attempt uint64) js.Msg {
	t.Helper()
	batch, err := c.Fetch(1, js.FetchMaxWait(time.Second), js.FetchMaxBytes(c.CachedInfo().Config.MaxRequestMaxBytes))
	requireHistory(t, err)
	m := <-batch.Messages()
	if m == nil {
		t.Fatalf("no delivery of %d after %d attempts: %v", seq, attempt, batch.Error())
	}
	md, err := m.Metadata()
	requireHistory(t, err)
	if md.Sequence.Stream != seq || md.NumDelivered != attempt {
		t.Fatalf("wrong delivery: %+v", md)
	}
	return m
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
	requireHistory(t, err)
}

func (h history) exhaustDelivery(t *testing.T, c js.Consumer, seq uint64) js.Stream {
	t.Helper()
	limit := uint64(c.CachedInfo().Config.MaxDeliver)
	for attempt := uint64(1); attempt <= limit; attempt++ {
		msg := fetchDelivery(t, c, seq, attempt)
		if attempt < limit {
			requireHistory(t, msg.Nak())
		}
	}
	alerts, err := h.admin.JS.Stream(h.ctx, "JS_ADVISORIES")
	requireHistory(t, err)
	pollUntil(t, h.ctx, 20*time.Millisecond, "waiting for advisory", func() (bool, error) {
		info, err := alerts.Info(h.ctx)
		if err != nil {
			return false, err
		}
		return info.State.Msgs == 1, nil
	})
	return alerts
}

func (h history) exhaust(t *testing.T, c js.Consumer, seq uint64) js.Stream {
	t.Helper()
	alerts := h.exhaustDelivery(t, c, seq)
	current, err := c.Info(h.ctx)
	requireHistory(t, err)
	if current.AckFloor.Stream != 0 || current.NumAckPending != 1 || current.NumPending != 0 {
		t.Fatalf("expected stalled ACK floor and only the earlier delivery pending: %+v", current)
	}
	return alerts
}

func TestReconcileLostFinalDelivery(t *testing.T) {
	h := newHistory(t)
	run := h.command(t)
	messages := loadDrafted(t)

	h.verifyMissedFinalDeliveryAndLateCommit(t, run, messages)
	h.verifyRedriveRecoveredDelivery(t, messages)
	h.verifyAdvisoryExhaustionAndConflict(t, run, messages)
	h.verifyPreviousGenerationAdvisory(t)
}

func (h history) verifyMissedFinalDeliveryAndLateCommit(t *testing.T, run func(...string) reconcile.Report, messages map[string]event.Message) {
	t.Helper()
	h.send(t, messages["legacy"], 1)
	h.send(t, messages["current"], 2)
	initial := run("-init", "-start", "1", "-window", "5m")
	if initial.Pending != 2 || initial.EarliestDeadline == nil || initial.Captured != 0 {
		t.Fatalf("normal processing grace: %+v", initial)
	}
	c, err := h.subscriber.JS.Consumer(h.ctx, h.sub.Stream, h.sub.Durable)
	requireHistory(t, err)
	requireHistory(t, fetchDelivery(t, c, 1, 1).NakWithDelay(time.Minute))
	alerts := h.exhaust(t, c, 2)
	h.subscriber.Conn.Close()
	requireHistory(t, alerts.Purge(h.ctx))
	late, err := h.pool.Begin(h.ctx)
	requireHistory(t, err)
	defer func() { _ = postgres.Rollback(h.ctx, late) }()
	d := inbox.Delivery{
		LogicalConsumer: h.sub.LogicalConsumer, Stream: h.sub.Stream, Generation: h.sub.Generation,
		Sequence: 1, Message: messages["legacy"],
	}
	requireHistory(t, rehearsal.Apply(h.ctx, late, d))
	report := run("-window", "1ms")
	if report.Captured != 2 || report.Pending != 0 || report.Advisories != 0 || !report.AdvisoriesAvailable || report.OpenRanges != 0 {
		t.Fatalf("missed final delivery: %+v", report)
	}
	h.assertSQL(t, "original sequence 2 missing or misclassified",
		"SELECT original_payload=$1 AND failure_code='missing' FROM app.inbox_quarantine WHERE stream_sequence=2", messages["current"].Data)
	requireHistory(t, late.Commit(h.ctx))
	h.send(t, messages["duplicate"], 3)
	d.Message = messages["duplicate"]
	d.Sequence = 3
	requireHistory(t, inbox.Process(h.ctx, h.pool, d, rehearsal.Apply))
	report = run("-window", "1ms")
	if report.Captured != 0 || report.Pending != 0 || report.ThroughSequence != 3 {
		t.Fatalf("replayed sequence after late commit: %+v", report)
	}
	var effects, copies int
	requireHistory(t, h.pool.QueryRow(h.ctx, "SELECT (SELECT count(*) FROM app.audit_entry),(SELECT count(*) FROM app.inbox_quarantine)").Scan(&effects, &copies))
	if effects != 1 || copies != 2 {
		t.Fatalf("late commit: %d effects, %d copies", effects, copies)
	}
}

func (h history) verifyRedriveRecoveredDelivery(t *testing.T, messages map[string]event.Message) {
	t.Helper()
	var caseID string
	requireHistory(t, h.pool.QueryRow(h.ctx, `SELECT quarantine_id::text FROM app.inbox_quarantine
		WHERE logical_consumer=$1 AND stream_generation=$2 AND stream_sequence=2
		AND resolution_state='investigating'`, h.sub.LogicalConsumer, h.sub.Generation).Scan(&caseID))
	approval := redrive.Approval{
		ID: uuid.New().String(), CaseID: caseID, Consumer: h.sub.LogicalConsumer,
		Actor: "audit-owner", Action: redrive.ActionRedrive, Reason: "Recover missing final delivery", Budget: 1,
	}
	handler := redrive.Handler{Apply: rehearsal.Apply, Match: rehearsal.Match}
	repaired, err := redrive.Run(h.ctx, h.pool, approval, handler)
	requireHistory(t, err)
	if repaired.State != redrive.StateResolvedRedriven {
		t.Fatalf("redrive left missing delivery unresolved: %+v", repaired)
	}
	approval.ID = uuid.New().String()
	if _, err := redrive.Run(h.ctx, h.pool, approval, handler); !errors.Is(err, redrive.ErrDenied) {
		t.Fatalf("second redrive: %v", err)
	}
	h.assertSQL(t, "recovered original did not produce one matching Audit entry", `SELECT (SELECT count(*)=2 FROM app.audit_entry)
		AND q.resolution_state='resolved_redriven' AND r.result='applied' AND i.payload_sha256=q.payload_sha256
		FROM app.inbox_quarantine q JOIN app.inbox_recovery r ON r.decision_id=q.redrive_id
		JOIN app.inbox i USING (logical_consumer,event_id)
		JOIN app.audit_entry a USING (logical_consumer,event_id)
		WHERE q.quarantine_id=$1 AND q.event_id=$2`, caseID, event.ExtractID(messages["current"]))
}

func (h history) verifyAdvisoryExhaustionAndConflict(t *testing.T, run func(...string) reconcile.Report, messages map[string]event.Message) {
	t.Helper()
	again, err := jetstream.Open(h.ctx, h.server.Config(broker.Subscriber))
	requireHistory(t, err)
	defer again.Conn.Close()
	c, err := again.JS.Consumer(h.ctx, h.sub.Stream, h.sub.Durable)
	requireHistory(t, err)
	requireHistory(t, fetchDelivery(t, c, 3, 1).DoubleAck(h.ctx))
	h.publish(t, h.sub.Filter, 4)
	h.exhaust(t, c, 4)
	h.send(t, messages["conflict"], 5)
	report := run("-window", "5m")
	if report.Advisories != 1 || report.Captured != 1 || report.Pending != 1 {
		t.Fatalf("expected exact lookup of exhausted sequence: %+v", report)
	}
	report = run("-window", "1ms")
	if report.Captured != 1 || report.Pending != 0 {
		t.Fatalf("unresolved conflict: %+v", report)
	}
	h.assertSQL(t, "conflicting duplicate was counted as applied",
		"SELECT failure_code='conflict' FROM app.inbox_quarantine WHERE stream_sequence=5")
}

func (h history) verifyPreviousGenerationAdvisory(t *testing.T) {
	t.Helper()
	stream, err := h.admin.JS.Stream(h.ctx, h.sub.Stream)
	requireHistory(t, err)
	h.recreateStream(t, stream.CachedInfo().Config, 4)
	h.sub.Generation = "replacement"
	requireHistory(t, h.sub.Register(h.ctx, h.pool, h.recovery.JS, 4, time.Minute))
	report, err := h.sub.Scan(h.ctx, h.pool, h.recovery.JS, time.Minute)
	requireHistory(t, err)
	if report.Pending != 1 || report.Captured != 0 || report.UnverifiedAdvisories != 1 {
		t.Fatalf("advisory from previous generation: %+v", report)
	}
}

func (h history) publish(t *testing.T, subject string, seq uint64) event.Message {
	t.Helper()
	id := uuid.NewV7()
	binding := event.Binding{Subject: subject, Source: "/orders", Type: "orders.test.v1", Schema: "urn:test:v1"}
	m, err := binding.Encode(id.String(), "orders/1", 1, time.Now(), []byte{8, 1})
	requireHistory(t, err)
	h.send(t, m, seq)
	return m
}

func (h history) send(t *testing.T, m event.Message, seq uint64) {
	t.Helper()
	ack, err := h.publisher.JS.PublishMsg(h.ctx, &nats.Msg{Subject: m.Subject, Header: m.Header, Data: m.Data})
	requireHistory(t, err)
	if ack.Duplicate || ack.Sequence != seq {
		t.Fatalf("publication at %d: %+v", seq, ack)
	}
}

func TestReconcileSourceChecks(t *testing.T) {
	h := newHistory(t)
	consumer, generation, durable := h.sub, h.sub, h.sub
	consumer.LogicalConsumer += " "
	generation.Generation = " " + generation.Generation
	durable.Durable += "\u00a0"
	for _, tc := range []struct {
		field string
		sub   reconcile.Subscription
	}{
		{field: "consumer", sub: consumer},
		{field: "generation", sub: generation},
		{field: "durable", sub: durable},
	} {
		if err := tc.sub.Register(h.ctx, h.pool, h.recovery.JS, 1, 0); !errors.Is(err, reconcile.ErrSubscription) {
			t.Errorf("registration with padded %s returned %v, want ErrSubscription", tc.field, err)
		}
	}
	var registrations int
	requireHistory(t, h.pool.QueryRow(h.ctx, "SELECT count(*) FROM app.inbox_subscription").Scan(&registrations))
	if registrations != 0 {
		t.Fatalf("invalid names created %d subscriptions", registrations)
	}
	stream, err := h.recovery.JS.Stream(h.ctx, h.sub.Stream)
	requireHistory(t, err)
	h.publish(t, h.sub.Filter, 1)
	h.publish(t, h.sub.Filter, 2)
	first, err := stream.GetMsg(h.ctx, 1)
	requireHistory(t, err)
	requireHistory(t, h.sub.Register(h.ctx, h.pool, h.recovery.JS, 1, 0))
	cfg := stream.CachedInfo().Config
	cfg.MaxAge /= 2
	var sourceReads int
	reader, err := js.New(h.recovery.Conn, js.WithClientTrace(&js.ClientTrace{
		RequestSent: func(subject string, request []byte) {
			if h.pool.Stat().AcquiredConns() != 0 {
				t.Fatal("broker call held a database connection")
			}
			if subject != "$JS.API.STREAM.INFO.ORDERS" {
				return
			}
			if bytes.Contains(request, []byte("deleted_details")) {
				_, err := h.admin.JS.UpdateStream(h.ctx, cfg)
				requireHistory(t, err)
				return
			}
			sourceReads++
		},
	}))
	requireHistory(t, err)
	report, err := h.sub.Scan(h.ctx, h.pool, reader, time.Minute)
	requireHistory(t, err)
	if report.Pending != 2 || report.EarliestDeadline == nil || !report.EarliestDeadline.Equal(first.Time.Add(cfg.MaxAge)) {
		t.Fatalf("pending deadline ignored final retention: %+v", report)
	}
	if sourceReads != 1 {
		t.Fatalf("got %d stream info requests before final coverage, want only the initial read", sourceReads)
	}

	var fetched, replaced bool
	reader, err = js.New(h.recovery.Conn, js.WithClientTrace(&js.ClientTrace{
		RequestSent: func(subject string, _ []byte) {
			if h.pool.Stat().AcquiredConns() != 0 {
				t.Fatal("source validation held a database connection")
			}
			if subject == "$JS.API.STREAM.MSG.GET.ORDERS" {
				fetched = true
			}
			if fetched && !replaced && subject == "$JS.API.STREAM.INFO.ORDERS" {
				replaced = true
				h.recreateStream(t, cfg, 2)
			}
		},
	}))
	requireHistory(t, err)
	if _, err := h.sub.Scan(h.ctx, h.pool, reader, 0); !replaced || !errors.Is(err, reconcile.ErrGeneration) {
		t.Fatalf("replacement during capture: replaced=%v, err=%v", replaced, err)
	}
	h.assertSQL(t, "source replacement changed custody or progress", `SELECT pass_count=1 AND pending_sequences=ARRAY[1,2]::bigint[]
		AND NOT EXISTS (SELECT FROM app.inbox_quarantine) FROM app.inbox_subscription`)
}

func TestReconcileLateEvidence(t *testing.T) {
	h := newHistory(t)
	requireHistory(t, h.sub.Register(h.ctx, h.pool, h.recovery.JS, 1, 0))
	messages := loadDrafted(t)
	originals := []event.Message{messages["legacy"], messages["current"]}
	for i, m := range originals {
		h.send(t, m, uint64(i+1))
	}
	var fetched, committed int
	reader, err := js.New(h.recovery.Conn, js.WithClientTrace(&js.ClientTrace{
		RequestSent: func(subject string, request []byte) {
			if subject == "$JS.API.STREAM.MSG.GET.ORDERS" {
				fetched++
			}
			if subject != "$JS.API.STREAM.INFO.ORDERS" || fetched == committed || bytes.Contains(request, []byte("deleted_details")) {
				return
			}
			if fetched != committed+1 || fetched > len(originals) {
				t.Fatalf("unexpected capture check after %d reads and %d commits", fetched, committed)
			}
			d := inbox.Delivery{
				LogicalConsumer: h.sub.LogicalConsumer, Stream: h.sub.Stream,
				Generation: h.sub.Generation, Sequence: uint64(fetched), Message: originals[fetched-1],
			}
			requireHistory(t, inbox.Transact(h.ctx, h.pool, func(tx pgx.Tx) error {
				if d.Sequence == 1 {
					return rehearsal.Apply(h.ctx, tx, d)
				}
				return inbox.CaptureTx(h.ctx, tx, d, inbox.Exhausted)
			}))
			committed++
		},
	}))
	requireHistory(t, err)
	report, err := h.sub.Scan(h.ctx, h.pool, reader, 0)
	requireHistory(t, err)
	if committed != 2 || report.Captured != 0 || report.Pending != 0 || report.ThroughSequence != 2 {
		t.Fatalf("concurrent custody lost: committed=%d, report=%+v", committed, report)
	}
	h.assertSQL(t, "late receipt or quarantine was captured again", `SELECT (SELECT count(*)=1 FROM app.audit_entry)
		AND (SELECT count(*)=1 AND bool_and(stream_sequence=2 AND attempt_count=1) FROM app.inbox_quarantine)`)
}

func TestReconcileDeletionDuringPass(t *testing.T) {
	h := newHistory(t)
	stream, err := h.admin.JS.Stream(h.ctx, h.sub.Stream)
	requireHistory(t, err)
	h.publish(t, "orders.amended.v1", 1)
	h.publish(t, h.sub.Filter, 2)
	middle := h.publish(t, h.sub.Filter, 3)
	h.publish(t, h.sub.Filter, 4)
	h.publish(t, "orders.amended.v1", 5)
	requireHistory(t, h.sub.Register(h.ctx, h.pool, h.recovery.JS, 1, time.Minute))
	initial, err := h.sub.Scan(h.ctx, h.pool, h.recovery.JS, time.Minute)
	requireHistory(t, err)
	if initial.Pending != 3 || initial.EarliestDeadline == nil {
		t.Fatalf("initial processing window: %+v", initial)
	}
	h.captureExhausted(t, 3, middle)
	reader, err := js.New(h.recovery.Conn, js.WithClientTrace(&js.ClientTrace{
		RequestSent: func(subject string, request []byte) {
			if subject == "$JS.API.STREAM.INFO.ORDERS" && bytes.Contains(request, []byte("deleted_details")) {
				requireHistory(t, stream.Purge(h.ctx, js.WithPurgeSubject(h.sub.Filter)))
			}
		},
	}))
	requireHistory(t, err)
	report, err := h.sub.Scan(h.ctx, h.pool, reader, time.Minute)
	requireHistory(t, err)
	if report.Pending != 0 || report.EarliestDeadline != nil || report.OpenRanges != 2 {
		t.Fatalf("deleted pending deliveries: %+v", report)
	}
	h.assertSQL(t, "expected only the two unverified positions surrounding the capture", `SELECT count(*)=2 FROM app.inbox_reconcile_gaps
		WHERE from_sequence=to_sequence AND from_sequence IN (2,4)`)
}

func TestReconcileUnverifiedHistory(t *testing.T) {
	h := newHistory(t)
	stream, err := h.admin.JS.Stream(h.ctx, h.sub.Stream)
	requireHistory(t, err)
	cfg := stream.CachedInfo().Config
	originalAge := cfg.MaxAge
	cfg.MaxAge = time.Second
	cfg.Duplicates = 200 * time.Millisecond
	_, err = h.admin.JS.UpdateStream(h.ctx, cfg)
	requireHistory(t, err)
	h.publish(t, h.sub.Filter, 1)
	requireHistory(t, h.sub.Register(h.ctx, h.pool, h.recovery.JS, 2, 0))
	if err := h.sub.Register(h.ctx, h.pool, h.recovery.JS, 1, 0); err == nil {
		t.Fatal("changed subscription start")
	}
	h.publish(t, h.sub.Filter, 2)
	h.publish(t, h.sub.Filter, 3)
	expired := false
	reader, err := js.New(h.recovery.Conn, js.WithClientTrace(&js.ClientTrace{
		RequestSent: func(subject string, _ []byte) {
			if h.pool.Stat().AcquiredConns() != 0 {
				t.Fatal("broker read held a database connection")
			}
			if expired || subject != "$JS.API.STREAM.MSG.GET.ORDERS" {
				return
			}
			pollUntil(t, h.ctx, 10*time.Millisecond, "waiting for stream expiry", func() (bool, error) {
				info, err := stream.Info(h.ctx)
				if err != nil {
					return false, err
				}
				return info.State.FirstSeq == 4, nil
			})
			expired = true
			cfg.MaxAge = originalAge
			_, err = h.admin.JS.UpdateStream(h.ctx, cfg)
			requireHistory(t, err)
			h.publish(t, "orders.amended.v1", 4)
			h.publish(t, h.sub.Filter, 5)
		},
	}))
	requireHistory(t, err)
	report, err := h.sub.Scan(h.ctx, h.pool, reader, time.Microsecond)
	requireHistory(t, err)
	if !expired || report.ThroughSequence != 3 || report.OpenRanges != 1 || report.OldestOpenAt == nil || report.Captured != 0 {
		t.Fatalf("expiry and fixed bound: %+v", report)
	}
	for i := 1; i >= 0; i-- {
		report, err = h.sub.Scan(h.ctx, h.pool, h.recovery.JS, time.Microsecond)
		requireHistory(t, err)
		if report.ThroughSequence != 5 || report.OpenRanges != 1 || report.Captured != i {
			t.Fatalf("filtered scan: %+v", report)
		}
	}
	var first, last int
	requireHistory(t, h.pool.QueryRow(h.ctx, "SELECT from_sequence,to_sequence FROM app.inbox_reconcile_gaps WHERE state='open'").Scan(&first, &last))
	if first != 2 || last != 3 {
		t.Fatalf("lost subscription bounds %d..%d", first, last)
	}
	disposition := "UPDATE app.inbox_reconcile_gaps SET state='disposed',resolved_by='operator',resolved_at=clock_timestamp(),note='producer history unavailable' WHERE state='open'"
	if _, err := h.pool.Exec(h.ctx, disposition); err == nil {
		t.Fatal("worker disposed unresolved history")
	}
	owner, err := pgxpool.New(h.ctx, h.owner.DSN("audit_migrator"))
	requireHistory(t, err)
	defer owner.Close()
	tag, err := owner.Exec(h.ctx, disposition)
	requireHistory(t, err)
	if tag.RowsAffected() != 1 {
		t.Fatal("expected one disposition")
	}
	h.recreateStream(t, cfg, 5)
	if _, err := h.sub.Scan(h.ctx, h.pool, h.recovery.JS, time.Microsecond); !errors.Is(err, reconcile.ErrGeneration) {
		t.Fatalf("reused source generation: %v", err)
	}
	h.sub.Generation = "g2"
	requireHistory(t, h.sub.Register(h.ctx, h.pool, h.recovery.JS, 5, time.Microsecond))
	report, err = h.sub.Scan(h.ctx, h.pool, h.recovery.JS, time.Microsecond)
	requireHistory(t, err)
	if report.Captured != 1 || report.OpenRanges != 0 {
		t.Fatalf("new source: %+v", report)
	}
	h.assertSQL(t, "one generation overwrote another",
		"SELECT count(DISTINCT stream_generation)=2 FROM app.inbox_quarantine WHERE stream_sequence=5")
	h.publish(t, h.sub.Filter, 6)
	middle := h.publish(t, h.sub.Filter, 7)
	h.publish(t, h.sub.Filter, 8)
	report, err = h.sub.Scan(h.ctx, h.pool, h.recovery.JS, time.Minute)
	requireHistory(t, err)
	if report.Pending != 3 || report.ThroughSequence != 8 {
		t.Fatalf("normal processing window: %+v", report)
	}
	h.captureExhausted(t, 7, middle)
	requireHistory(t, stream.Purge(h.ctx))
	h.publish(t, h.sub.Filter, 9)
	ctx, cancel := context.WithCancel(h.ctx)
	defer cancel()
	reader, err = js.New(h.recovery.Conn, js.WithClientTrace(&js.ClientTrace{
		RequestSent: func(subject string, _ []byte) {
			if subject == "$JS.API.STREAM.MSG.GET.ORDERS" {
				cancel()
			}
		},
	}))
	requireHistory(t, err)
	if _, err := h.sub.Scan(ctx, h.pool, reader, time.Minute); err == nil {
		t.Fatal("inaccessible source reported as a successful scan")
	}
	h.assertSQL(t, "interrupted scan advanced coverage",
		"SELECT through_sequence=8 AND pending_sequences=ARRAY[6,7,8]::bigint[] AND pass_count=2 FROM app.inbox_subscription WHERE stream_generation='g2'")
	report, err = h.sub.Scan(h.ctx, h.pool, h.recovery.JS, time.Minute)
	requireHistory(t, err)
	if report.OpenRanges != 2 || report.Pending != 1 || report.ThroughSequence != 9 {
		t.Fatalf("previously pending positions: %+v", report)
	}
	h.assertSQL(t, "unverified ranges included a proven capture or lost an earlier pending position",
		"SELECT count(*)=2 FROM app.inbox_reconcile_gaps WHERE stream_generation='g2' AND from_sequence=to_sequence AND from_sequence IN (6,8)")
}

func TestReconcileUnavailableAdvisories(t *testing.T) {
	h := newHistory(t)
	requireHistory(t, h.sub.Register(h.ctx, h.pool, h.recovery.JS, 1, time.Minute))
	h.publish(t, h.sub.Filter, 1)
	requireHistory(t, h.admin.JS.DeleteStream(h.ctx, "JS_ADVISORIES"))

	report, err := h.sub.Scan(h.ctx, h.pool, h.recovery.JS, 0)
	requireHistory(t, err)
	if report.AdvisoriesAvailable || report.Advisories != 0 || report.Captured != 1 || report.Pending != 0 ||
		report.ThroughSequence != 1 || report.OpenRanges != 0 {
		t.Fatalf("unavailable advisories report: %+v", report)
	}
	h.assertSQL(t, "unavailable advisories prevented capture or coverage update", `SELECT
		(SELECT pass_count=1 AND through_sequence=1 FROM app.inbox_subscription)
		AND (SELECT count(*)=1 AND bool_and(stream_sequence=1 AND failure_code='missing') FROM app.inbox_quarantine)`)
}

func TestReconcilePurgedAdvisorySequence(t *testing.T) {
	h := newHistory(t)
	requireHistory(t, h.sub.Register(h.ctx, h.pool, h.recovery.JS, 1, time.Minute))
	h.publish(t, "orders.amended.v1", 1)
	h.publish(t, h.sub.Filter, 2)
	h.publish(t, "orders.amended.v1", 3)

	c, err := h.subscriber.JS.Consumer(h.ctx, h.sub.Stream, h.sub.Durable)
	requireHistory(t, err)
	h.exhaustDelivery(t, c, 2)

	stream, err := h.admin.JS.Stream(h.ctx, h.sub.Stream)
	requireHistory(t, err)
	requireHistory(t, stream.Purge(h.ctx, js.WithPurgeSubject(h.sub.Filter)))
	recoveryStream, err := h.recovery.JS.Stream(h.ctx, h.sub.Stream)
	requireHistory(t, err)
	if _, err := recoveryStream.GetMsg(h.ctx, 2); !errors.Is(err, js.ErrMsgNotFound) {
		t.Fatalf("expected purged sequence 2 to be missing, got %v", err)
	}

	report, err := h.sub.Scan(h.ctx, h.pool, h.recovery.JS, time.Minute)
	requireHistory(t, err)
	if !report.AdvisoriesAvailable || report.Advisories != 0 || report.UnverifiedAdvisories != 0 ||
		report.Captured != 0 || report.Pending != 0 || report.ThroughSequence != 3 || report.OpenRanges != 1 {
		t.Fatalf("purged advisory scan: %+v", report)
	}
	h.assertSQL(t, "purged advisory sequence did not record open gap at sequence 2",
		"SELECT count(*)=1 FROM app.inbox_reconcile_gaps WHERE state='open' AND from_sequence=2 AND to_sequence=2")

	report, err = h.sub.Scan(h.ctx, h.pool, h.recovery.JS, time.Minute)
	requireHistory(t, err)
	if !report.AdvisoriesAvailable || report.Advisories != 0 || report.OpenRanges != 1 || report.ThroughSequence != 3 {
		t.Fatalf("repeat scan with purged advisory: %+v", report)
	}
	h.assertSQL(t, "repeat scan did not advance pass_count",
		"SELECT pass_count=2 AND through_sequence=3 FROM app.inbox_subscription")
}

func TestReconcileRetentionWindowBounds(t *testing.T) {
	h := newHistory(t)
	stream, err := h.admin.JS.Stream(h.ctx, h.sub.Stream)
	requireHistory(t, err)
	cfg := stream.CachedInfo().Config
	maxAge := cfg.MaxAge

	for _, window := range []time.Duration{-time.Second, maxAge, maxAge + time.Second} {
		if err := h.sub.Register(h.ctx, h.pool, h.recovery.JS, 1, window); !errors.Is(err, reconcile.ErrSubscription) {
			t.Fatalf("Register(window=%v, maxAge=%v) = %v, want ErrSubscription", window, maxAge, err)
		}
	}
	h.assertSQL(t, "rejected retention windows created a subscription",
		"SELECT count(*)=0 FROM app.inbox_subscription")

	requireHistory(t, h.sub.Register(h.ctx, h.pool, h.recovery.JS, 1, time.Minute))
	h.publish(t, h.sub.Filter, 1)

	for _, window := range []time.Duration{-time.Second, maxAge, maxAge + time.Second} {
		if _, err := h.sub.Scan(h.ctx, h.pool, h.recovery.JS, window); !errors.Is(err, reconcile.ErrSubscription) {
			t.Fatalf("Scan(window=%v, maxAge=%v) = %v, want ErrSubscription", window, maxAge, err)
		}
	}

	shrunkAge := maxAge / 2
	shrunk := false
	reader, err := js.New(h.recovery.Conn, js.WithClientTrace(&js.ClientTrace{
		RequestSent: func(subject string, request []byte) {
			if subject != "$JS.API.STREAM.INFO.ORDERS" || !bytes.Contains(request, []byte("deleted_details")) || shrunk {
				return
			}
			shrunk = true
			updated := cfg
			updated.MaxAge = shrunkAge
			_, err := h.admin.JS.UpdateStream(h.ctx, updated)
			requireHistory(t, err)
		},
	}))
	requireHistory(t, err)
	if _, err := h.sub.Scan(h.ctx, h.pool, reader, shrunkAge); !shrunk || !errors.Is(err, reconcile.ErrSubscription) {
		t.Fatalf("mid-scan MaxAge shrink: shrunk=%v, err=%v, want ErrSubscription", shrunk, err)
	}
	h.assertSQL(t, "rejected retention window advanced coverage",
		"SELECT pass_count=0 AND through_sequence=0 FROM app.inbox_subscription")
}

func TestReconcileConcurrentPassConflict(t *testing.T) {
	h := newHistory(t)
	requireHistory(t, h.sub.Register(h.ctx, h.pool, h.recovery.JS, 1, time.Minute))
	h.publish(t, h.sub.Filter, 1)

	interleaved := false
	reader, err := js.New(h.recovery.Conn, js.WithClientTrace(&js.ClientTrace{
		RequestSent: func(subject string, request []byte) {
			if subject != "$JS.API.STREAM.INFO.ORDERS" || !bytes.Contains(request, []byte("deleted_details")) || interleaved {
				return
			}
			interleaved = true
			h.publish(t, h.sub.Filter, 2)
			concurrent, err := h.sub.Scan(h.ctx, h.pool, h.recovery.JS, time.Minute)
			requireHistory(t, err)
			if concurrent.ThroughSequence != 2 || concurrent.Pending != 2 {
				t.Fatalf("concurrent pass report: %+v", concurrent)
			}
		},
	}))
	requireHistory(t, err)

	if _, err := h.sub.Scan(h.ctx, h.pool, reader, time.Minute); !interleaved || !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("stale pass after concurrent completion: interleaved=%v, err=%v, want pgx.ErrNoRows", interleaved, err)
	}
	h.assertSQL(t, "stale pass regressed coverage or incremented pass_count",
		"SELECT pass_count=1 AND through_sequence=2 AND pending_sequences=ARRAY[1,2]::bigint[] FROM app.inbox_subscription")
}
