//go:build integration

package e2e_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"maps"
	"strings"
	"syscall"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"

	"example.com/backend/examples/messaging/orders/integration"
	"example.com/backend/internal/platform/inbox/reconcile"
	"example.com/backend/internal/platform/inbox/redrive"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func connectAdmin(t *testing.T, ctx context.Context, dsn string) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(ctx, dsn)
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		_ = conn.Close(cleanCtx)
	})
	return conn
}

func TestRecoveryCommands(t *testing.T) {
	t.Parallel()
	const marker = "private-diagnostic-marker"
	bin := buildCommands(t, shopRoot+"/audit/cmd/audit-reconcile", shopRoot+"/audit/cmd/audit-redrive", shopRoot+"/orders/cmd/orders-repair")
	pg := pgtest.Start(t)
	pg.Provision(t, shopRoot+"/audit", "audit", "worker")
	pg.Provision(t, shopRoot+"/orders", "orders", "app,worker")
	s := broker.Start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	audit := connectAdmin(t, ctx, pg.AdminDSN("audit"))
	orders := connectAdmin(t, ctx, pg.AdminDSN("orders"))

	invoke := func(name string, cfg map[string]any, failure string, interrupt func(*probe.Process), flags ...string) []byte {
		t.Helper()
		proc := probe.StartProcess(t, probe.ProcessConfig{}, bin+"/"+name, append([]string{"-f", config(t, cfg)}, flags...)...)
		if interrupt != nil {
			interrupt(proc)
		}
		waitCtx, stop := context.WithTimeout(ctx, 5*time.Second)
		defer stop()
		err := proc.WaitContext(waitCtx)
		if errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("%s timed out: stdout %q, stderr %q", name, proc.Stdout(), proc.Stderr())
		}
		stdout, stderr := proc.Stdout(), proc.Stderr()
		if strings.Contains(stdout, marker) || strings.Contains(stderr, marker) {
			t.Fatalf("%s exposed private configuration", name)
		}
		if strings.Contains(stderr, "Got signal") || strings.Contains(stderr, "shutting down...") {
			t.Fatalf("%s invoked go-zero proc signal handler: %s", name, stderr)
		}
		if failure != "" {
			code, ok := proc.ExitCode()
			if err == nil || !ok || code != 1 || stdout != "" || !strings.Contains(stderr, failure) {
				t.Fatalf("%s: expected %q on stderr, got %v, stdout %q, stderr %q", name, failure, err, stdout, stderr)
			}
		} else if err != nil || stdout == "" {
			t.Fatalf("%s: %v, stderr %q", name, err, stderr)
		}
		return []byte(stdout)
	}
	loseReply := func(db *pgx.Conn, login, table string, cfg map[string]any, commit bool) (map[string]any, func(*probe.Process)) {
		t.Helper()
		gate := pg.Gate(t, login)
		gatedCfg := maps.Clone(cfg)
		gatedCfg["Postgres"] = gate.Config
		release := barrier(t, db, table, commit)
		return gatedCfg, func(p *probe.Process) {
			t.Helper()
			defer func() {
				gate.Drop()
				release()
			}()
			blocked(t, db, login, commit)
			gate.Hold()
			release()
			gate.Wait(t)
			check(t, p.Signal(syscall.SIGTERM))
			gate.Wait(t)
			gate.Drop()
		}
	}
	cfg := map[string]any{"JetStream": s.Config(broker.Recovery), "LogicalConsumer": auditName, "Durable": auditDurable, "Generation": "g1"}
	invoke("audit-reconcile", cfg, "verify subscription", nil, "-init")
	gatedCfg, interrupt := loseReply(audit, "audit_worker", "inbox_subscription", cfg, false)
	invoke("audit-reconcile", gatedCfg, "reconciliation incomplete", interrupt, "-init", "-start", "1")
	assertSQL(t, audit, `SELECT pass_count=0 FROM app.inbox_subscription`)

	app, err := postgres.NewPool(ctx, "orders", pg.Config("orders_app"))
	check(t, err)
	defer app.Close()
	check(t, rehearsal.Save(ctx, app, uuid.New().String()))
	var id int64
	var pub outbox.PublishEventV1
	check(t, orders.QueryRow(ctx, `UPDATE app.river_job SET state='discarded',finalized_at=now() WHERE kind=$1 RETURNING id,args`, outbox.Kind).Scan(&id, &pub))
	m, err := pub.Message()
	check(t, err)
	publisher, err := jetstream.Open(ctx, s.Config(broker.Publisher))
	check(t, err)
	defer publisher.Conn.Close()
	_, err = publisher.Publish(ctx, pub.Destination, &nats.Msg{Subject: m.Subject, Header: m.Header, Data: m.Data})
	check(t, err)
	cfg["Postgres"] = pg.Config("audit_worker")
	var scan reconcile.Report
	check(t, json.Unmarshal(invoke("audit-reconcile", cfg, "", nil, "-window", "0"), &scan))
	if scan.Generation != "g1" || scan.CompletedAt.IsZero() || scan.Captured != 1 {
		t.Fatal("missing scan result")
	}

	a := redrive.Approval{ID: uuid.New().String(), Consumer: auditName, Actor: marker, Reason: marker, Action: "inspect"}
	check(t, audit.QueryRow(ctx, "SELECT quarantine_id::text FROM app.inbox_quarantine").Scan(&a.CaseID))
	cfg = map[string]any{"Postgres": pg.Config("audit_worker"), "Approval": map[string]any{
		"ID": a.ID, "Consumer": a.Consumer, "CaseID": a.CaseID, "Action": a.Action, "Actor": a.Actor, "Reason": a.Reason,
	}}
	invoke("audit-redrive", cfg, "recovery_denied", nil)
	assertSQL(t, audit, "SELECT NOT EXISTS(TABLE app.inbox_recovery)")
	cfg["Approval"] = a
	var report redrive.Report
	check(t, json.Unmarshal(invoke("audit-redrive", cfg, "", nil), &report))
	if report.CaseID != a.CaseID || report.State != "investigating" {
		t.Fatal("missing inspection result")
	}
	invoke("audit-redrive", cfg, "recovery_denied", nil)
	a.ID, a.Action, a.Budget = uuid.New().String(), "redrive", 1
	cfg["Approval"] = a
	gatedCfg, interrupt = loseReply(audit, "audit_worker", "inbox_recovery", cfg, true)
	invoke("audit-redrive", gatedCfg, "inbox commit uncertain", interrupt)
	assertSQL(t, audit, `SELECT result='started' AND finished_at IS NULL AND NOT EXISTS(TABLE app.inbox)
		AND NOT EXISTS(TABLE app.audit_entry) FROM app.inbox_recovery WHERE decision_id=$1`, a.ID)

	decision := map[string]any{"approval_id": uuid.New().String(), "job_id": id, "event_id": pub.EventID, "state": "discarded", "attempt": 0, "actor": marker, "action": "inspect", "reason": marker}
	cfg = map[string]any{"Postgres": pg.Config("orders_worker"), "JetStream": s.Config(broker.Recovery), "Operator": marker, "ApprovalFile": config(t, decision)}
	if out := invoke("orders-repair", cfg, "", nil); string(out) != "publication review recorded first=1 last=1 accepted_sequence=1\n" {
		t.Fatalf("unexpected repair summary %q", out)
	}
	const uncertain = "publication repair unconfirmed"
	invoke("orders-repair", cfg, uncertain, nil)
	decision["approval_id"] = uuid.New().String()
	cfg["ApprovalFile"] = config(t, decision)
	release := barrier(t, orders, "publication_repair", false)
	invoke("orders-repair", cfg, uncertain, func(p *probe.Process) {
		t.Cleanup(release)
		blocked(t, orders, "orders_worker", false)
		check(t, p.Signal(syscall.SIGTERM))
	})
	release()
	assertSQL(t, orders, `SELECT NOT EXISTS(SELECT FROM app.publication_repair WHERE approval_id=$1)`, decision["approval_id"])
	gatedCfg, interrupt = loseReply(orders, "orders_worker", "publication_repair", cfg, true)
	invoke("orders-repair", gatedCfg, uncertain, interrupt)
	assertSQL(t, orders, `SELECT count(*)=2 AND count(*) FILTER(WHERE approval_id=$1)=1 FROM app.publication_repair`, decision["approval_id"])
}
