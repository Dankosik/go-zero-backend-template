//go:build integration

package e2e_test

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"

	"example.com/backend/examples/messaging/orders/integration"
	"example.com/backend/internal/platform/inbox/reconcile"
	"example.com/backend/internal/platform/inbox/redrive"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/recovery"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestWorkerAndRecoveryConfiguration(t *testing.T) {
	t.Parallel()
	db := postgres.Config{
		Address: "127.0.0.1:5432", Database: "audit", User: "audit_worker",
		PasswordFile: "password", CAFile: "postgres.pem", MaxConns: 4,
	}
	broker := jetstream.Config{
		URL: "tls://127.0.0.1:4222", CAFile: "broker.pem", CertFile: "client.pem",
		KeyFile: "client.key", InboxPrefix: "_INBOX.audit",
	}
	path := config(t, map[string]any{"Postgres": db, "JetStream": broker})
	for name, load := range map[string]func(string, any) error{"worker": local.Load, "recovery": recovery.Load} {
		var got struct {
			Postgres  postgres.Config  `json:"Postgres" yaml:"Postgres"`
			JetStream jetstream.Config `json:"JetStream" yaml:"JetStream"`
		}
		check(t, load(path, &got))
		if got.Postgres != db || got.JetStream != broker {
			t.Errorf("%s lost database or broker settings", name)
		}
	}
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
	audit, err := pgx.Connect(ctx, pg.AdminDSN("audit"))
	check(t, err)
	defer audit.Close(ctx)
	orders, err := pgx.Connect(ctx, pg.AdminDSN("orders"))
	check(t, err)
	defer orders.Close(ctx)

	invoke := func(name string, cfg map[string]any, failure string, interrupt func(*os.Process), flags ...string) []byte {
		t.Helper()
		deadline, stop := context.WithTimeout(ctx, 5*time.Second)
		defer stop()
		cmd := exec.CommandContext(deadline, bin+"/"+name, append([]string{"-f", config(t, cfg)}, flags...)...)
		var stdout, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		check(t, cmd.Start())
		if interrupt != nil {
			interrupt(cmd.Process)
		}
		err := cmd.Wait()
		if bytes.Contains(stdout.Bytes(), []byte(marker)) || bytes.Contains(stderr.Bytes(), []byte(marker)) {
			t.Fatalf("%s exposed private configuration", name)
		}
		if bytes.Contains(stderr.Bytes(), []byte("Got signal")) || bytes.Contains(stderr.Bytes(), []byte("shutting down...")) {
			t.Fatalf("%s invoked go-zero proc signal handler: %s", name, stderr.String())
		}
		if failure != "" {
			if err == nil || cmd.ProcessState.ExitCode() != 1 || stdout.Len() != 0 || !strings.Contains(stderr.String(), failure) {
				t.Fatalf("%s: expected %q on stderr, got %v, stdout %q, stderr %q", name, failure, err, stdout.String(), stderr.String())
			}
		} else if err != nil || stdout.Len() == 0 {
			t.Fatalf("%s: %v, stderr %q", name, err, stderr.String())
		}
		return stdout.Bytes()
	}
	loseReply := func(db *pgx.Conn, login, table string, cfg map[string]any, commit bool) func(*os.Process) {
		t.Helper()
		gate := pg.Gate(t, login)
		cfg["Postgres"] = gate.Config
		release := barrier(t, db, table, commit)
		return func(p *os.Process) {
			t.Helper()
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
	invoke("audit-reconcile", cfg, "reconciliation incomplete", loseReply(audit, "audit_worker", "inbox_subscription", cfg, false), "-init", "-start", "1")
	assertSQL(t, audit, `SELECT pass_count=0 FROM app.inbox_subscription`)

	app, err := postgres.NewPool(ctx, "orders", pg.Config("orders_app"))
	check(t, err)
	defer app.Close()
	check(t, rehearsal.Save(ctx, app, uuid.NewString()))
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

	a := redrive.Approval{ID: uuid.NewString(), Consumer: auditName, Actor: marker, Reason: marker, Action: "inspect"}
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
	a.ID, a.Action, a.Budget = uuid.NewString(), "redrive", 1
	cfg["Approval"] = a
	invoke("audit-redrive", cfg, "inbox commit uncertain", loseReply(audit, "audit_worker", "inbox_recovery", cfg, true))
	assertSQL(t, audit, `SELECT result='started' AND finished_at IS NULL AND NOT EXISTS(TABLE app.inbox)
		AND NOT EXISTS(TABLE app.audit_entry) FROM app.inbox_recovery WHERE decision_id=$1`, a.ID)

	decision := map[string]any{"approval_id": uuid.NewString(), "job_id": id, "event_id": pub.EventID, "state": "discarded", "attempt": 0, "actor": marker, "action": "inspect", "reason": marker}
	cfg = map[string]any{"Postgres": pg.Config("orders_worker"), "JetStream": s.Config(broker.Recovery), "Operator": marker, "ApprovalFile": config(t, decision)}
	if out := invoke("orders-repair", cfg, "", nil); string(out) != "publication review recorded first=1 last=1 accepted_sequence=1\n" {
		t.Fatalf("unexpected repair summary %q", out)
	}
	const uncertain = "publication repair unconfirmed"
	invoke("orders-repair", cfg, uncertain, nil)
	decision["approval_id"] = uuid.NewString()
	cfg["ApprovalFile"] = config(t, decision)
	release := barrier(t, orders, "publication_repair", false)
	invoke("orders-repair", cfg, uncertain, func(p *os.Process) {
		blocked(t, orders, "orders_worker", false)
		check(t, p.Signal(syscall.SIGTERM))
	})
	release()
	assertSQL(t, orders, `SELECT NOT EXISTS(SELECT FROM app.publication_repair WHERE approval_id=$1)`, decision["approval_id"])
	invoke("orders-repair", cfg, uncertain, loseReply(orders, "orders_worker", "publication_repair", cfg, true))
	assertSQL(t, orders, `SELECT count(*)=2 AND count(*) FILTER(WHERE approval_id=$1)=1 FROM app.publication_repair`, decision["approval_id"])
}
