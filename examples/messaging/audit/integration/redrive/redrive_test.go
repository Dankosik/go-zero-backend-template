//go:build integration

package redrive_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"os"
	"os/exec"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/messaging/audit/internal/consumer"
	"example.com/backend/examples/messaging/internal/drafted"
	v1 "example.com/backend/examples/messaging/internal/gen/events/orders/v1"
	"example.com/backend/examples/messaging/projection"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/inbox/redrive"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/tests/fixtures/pgtest"
)

var audit = redrive.Handler{Apply: consumer.Apply, Match: consumer.Match}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func cleanupContext(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	return context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
}

func provision(t *testing.T, owner string) (*pgtest.Cluster, *pgxpool.Pool) {
	t.Helper()
	cluster := pgtest.Start(t)
	cluster.Provision(t, "../../../"+owner, owner, "worker")
	pool, err := pgxpool.New(t.Context(), cluster.DSN(owner+"_worker"))
	check(t, err)
	t.Cleanup(pool.Close)
	return cluster, pool
}

func delivery(t *testing.T, seq uint64) inbox.Delivery {
	t.Helper()
	id := uuid.NewV7()
	msg, err := drafted.Encode(id.String(), time.Now(), &v1.OrderDrafted{
		DraftId: uuid.New().String(), ProductId: uuid.New().String(), Quantity: new(int32(3)),
		AmountMinor: new(int64(500)), Currency: "USD", OfferRevision: new(int64(1)),
	})
	check(t, err)
	return inbox.Delivery{Message: msg, Stream: drafted.Destination, LogicalConsumer: "audit.order_drafted", Generation: "g1", Sequence: seq}
}

func capture(t *testing.T, pool *pgxpool.Pool, d inbox.Delivery, reason inbox.Reason) redrive.Approval {
	t.Helper()
	ctx := t.Context()
	check(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error { return inbox.CaptureTx(ctx, tx, d, reason) }))
	a := redrive.Approval{
		ID: uuid.New().String(), Consumer: d.LogicalConsumer, Actor: "oncall",
		Reason: "decoder repaired", Action: redrive.ActionRedrive, Budget: 2,
	}
	check(t, pool.QueryRow(ctx, `SELECT quarantine_id::text FROM app.inbox_quarantine
		WHERE logical_consumer=$1 AND stream_sequence=$2`, d.LogicalConsumer, d.Sequence).Scan(&a.CaseID))
	return a
}

func verify(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	var ok bool
	check(t, pool.QueryRow(t.Context(), sql, args...).Scan(&ok))
	if !ok {
		t.Fatal(sql)
	}
}

func connectAdmin(t *testing.T, cluster *pgtest.Cluster, owner string) *pgx.Conn {
	t.Helper()
	admin, err := pgx.Connect(t.Context(), cluster.AdminDSN(owner))
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		_ = admin.Close(cleanCtx)
	})
	return admin
}

func TestRedriveDisposition(t *testing.T) {
	cluster, pool := provision(t, "audit")
	ctx := t.Context()
	d := delivery(t, 1)
	d.Message.Header["ce-id"] = []string{"sensitive-probe", "ambiguous"}
	a := capture(t, pool, d, inbox.Invalid)
	for _, invalid := range []redrive.Approval{a, capture(t, pool, delivery(t, 2), inbox.Conflict)} {
		if _, err := redrive.Run(ctx, pool, invalid, audit); !errors.Is(err, redrive.ErrDenied) {
			t.Fatalf("replayed unsafe case: %v", err)
		}
	}
	a.ID, a.Action, a.Budget = uuid.New().String(), redrive.ActionInspect, 0
	wrong := a
	wrong.Consumer = "unrelated"
	if _, err := redrive.Run(ctx, pool, wrong, audit); !errors.Is(err, redrive.ErrDenied) {
		t.Fatalf("wrong subscriber: %v", err)
	}
	file := t.TempDir() + "/inspect.json"
	raw, err := json.Marshal(map[string]any{"Postgres": cluster.Config("audit_worker"), "Approval": a})
	check(t, err)
	check(t, os.WriteFile(file, raw, 0o600))
	out, err := exec.CommandContext(ctx, "go", "run", "../../cmd/audit-redrive", "-f", file).CombinedOutput()
	if err != nil || bytes.Contains(out, []byte("sensitive-probe")) {
		t.Fatalf("inspection failed or disclosed evidence: %v", err)
	}
	var report redrive.Report
	check(t, json.Unmarshal(out, &report))
	if report.Starts != 0 || report.State != redrive.StateInvestigating || report.EventID != "" {
		t.Fatalf("unexpected case: %+v", report)
	}
	a.ID, a.Action, a.Dependents, a.Reason = uuid.New().String(), redrive.ActionDiscard, "none pending", "producer confirmed rejection"
	report, err = redrive.Run(ctx, pool, a, audit)
	check(t, err)
	if report.State != redrive.StateResolvedDiscarded {
		t.Fatal(report.State)
	}
	verify(t, pool, `SELECT actor='oncall' AND reason='producer confirmed rejection'
		AND dependents='none pending' AND result='discarded' AND finished_at IS NOT NULL
		AND NOT EXISTS (SELECT FROM app.audit_entry)
		AND (SELECT count(*)=2 FROM app.inbox_recovery WHERE result='refused')
		AND (SELECT count(*)=1 FROM app.inbox_recovery WHERE result='inspected')
		AND (SELECT original_payload=$2 FROM app.inbox_quarantine WHERE quarantine_id=$1)
		FROM app.inbox_recovery WHERE quarantine_id=$1 AND action='discard'`, a.CaseID, d.Message.Data)
	t.Run("uncertain commit", func(t *testing.T) {
		subCtx := t.Context()
		admin := connectAdmin(t, cluster, "audit")
		_, err := admin.Exec(subCtx, `CREATE FUNCTION app.interrupt_commit() RETURNS trigger LANGUAGE plpgsql
			AS $$ BEGIN RAISE SQLSTATE '40003' USING MESSAGE='sensitive-probe'; END $$;
			CREATE CONSTRAINT TRIGGER interrupt_commit AFTER INSERT ON app.audit_entry
			DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.interrupt_commit()`)
		check(t, err)
		t.Cleanup(func() {
			cleanCtx, cancel := cleanupContext(t)
			defer cancel()
			_, _ = admin.Exec(cleanCtx, `DROP TRIGGER IF EXISTS interrupt_commit ON app.audit_entry; DROP FUNCTION IF EXISTS app.interrupt_commit()`)
		})
		approval := capture(t, pool, delivery(t, 4), inbox.Missing)
		if _, err := redrive.Run(subCtx, pool, approval, audit); !errors.Is(err, inbox.ErrUncertain) {
			t.Fatalf("commit error: %v", err)
		}
		verify(t, pool, `SELECT resolution_state='outcome_unknown' AND redrive_id=$1
			AND (SELECT result='outcome_unknown' AND finished_at IS NULL FROM app.inbox_recovery WHERE decision_id=$1)
			FROM app.inbox_quarantine WHERE quarantine_id=$2`, approval.ID, approval.CaseID)
		_, err = admin.Exec(subCtx, `DROP TRIGGER interrupt_commit ON app.audit_entry; DROP FUNCTION app.interrupt_commit()`)
		check(t, err)
		report := reconcile(t, pool, approval)
		if report.State != redrive.StateInvestigating || report.Starts != 1 {
			t.Fatalf("unreconciled: %+v", report)
		}
		verify(t, pool, `SELECT result='absent' AND finished_at IS NOT NULL FROM app.inbox_recovery WHERE decision_id=$1`, approval.ID)
	})
	t.Run("case closure refused", func(t *testing.T) {
		subCtx := t.Context()
		admin := connectAdmin(t, cluster, "audit")
		_, err := admin.Exec(subCtx, `CREATE FUNCTION app.skip_closure() RETURNS trigger LANGUAGE plpgsql
			AS $$ BEGIN RETURN NULL; END $$;
			CREATE TRIGGER skip_closure BEFORE UPDATE ON app.inbox_quarantine FOR EACH ROW
			WHEN (NEW.resolution_state='resolved_redriven') EXECUTE FUNCTION app.skip_closure()`)
		check(t, err)
		t.Cleanup(func() {
			cleanCtx, cancel := cleanupContext(t)
			defer cancel()
			_, _ = admin.Exec(cleanCtx, `DROP TRIGGER IF EXISTS skip_closure ON app.inbox_quarantine; DROP FUNCTION IF EXISTS app.skip_closure()`)
		})
		approval := capture(t, pool, delivery(t, 3), inbox.Missing)
		if _, err := redrive.Run(subCtx, pool, approval, audit); !errors.Is(err, redrive.ErrRolledBack) {
			t.Fatalf("refused case closure: %v", err)
		}
		verify(t, pool, `SELECT resolution_state='investigating'
			AND NOT EXISTS (SELECT FROM app.inbox) AND NOT EXISTS (SELECT FROM app.audit_entry)
			AND (SELECT result='rolled_back' FROM app.inbox_recovery WHERE decision_id=$1)
			FROM app.inbox_quarantine WHERE quarantine_id=$2`, approval.ID, approval.CaseID)
		_, err = admin.Exec(subCtx, `DROP TRIGGER skip_closure ON app.inbox_quarantine; DROP FUNCTION app.skip_closure()`)
		check(t, err)
	})
	t.Run("mismatched audit outcome", func(t *testing.T) {
		subCtx := t.Context()
		admin := connectAdmin(t, cluster, "audit")
		d := delivery(t, 5)
		check(t, pgx.BeginFunc(subCtx, pool, func(tx pgx.Tx) error { return audit.Apply(subCtx, tx, d) }))
		d.Sequence = 6
		unknown := capture(t, pool, d, inbox.Missing)
		_, err := admin.Exec(subCtx, `CREATE FUNCTION app.interrupt_quarantine_commit() RETURNS trigger LANGUAGE plpgsql
			AS $$ BEGIN RAISE SQLSTATE '40003'; END $$;
			CREATE CONSTRAINT TRIGGER interrupt_quarantine_commit AFTER UPDATE ON app.inbox_quarantine
			DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
			WHEN (NEW.resolution_state='resolved_redriven') EXECUTE FUNCTION app.interrupt_quarantine_commit()`)
		check(t, err)
		t.Cleanup(func() {
			cleanCtx, cancel := cleanupContext(t)
			defer cancel()
			_, _ = admin.Exec(cleanCtx, `DROP TRIGGER IF EXISTS interrupt_quarantine_commit ON app.inbox_quarantine; DROP FUNCTION IF EXISTS app.interrupt_quarantine_commit()`)
		})
		if _, err := redrive.Run(subCtx, pool, unknown, audit); !errors.Is(err, inbox.ErrUncertain) {
			t.Fatalf("commit error: %v", err)
		}
		_, err = admin.Exec(subCtx, `DROP TRIGGER interrupt_quarantine_commit ON app.inbox_quarantine; DROP FUNCTION app.interrupt_quarantine_commit()`)
		check(t, err)
		_, err = admin.Exec(subCtx, `UPDATE app.audit_entry SET quantity=quantity+1, amount_minor=amount_minor+100
			WHERE logical_consumer=$1 AND event_id=$2`, d.LogicalConsumer, d.Message.Header["ce-id"][0])
		check(t, err)

		rec := unknown
		rec.ID, rec.AttemptID, rec.Action, rec.Budget = uuid.New().String(), unknown.ID, redrive.ActionReconcile, 0
		if _, err := redrive.Run(subCtx, pool, rec, audit); !errors.Is(err, redrive.ErrDenied) {
			t.Fatalf("reconcile mismatched audit outcome: %v, want ErrDenied", err)
		}
		verify(t, pool, `SELECT resolution_state='investigating'
			AND (SELECT result='conflict' AND finished_at IS NOT NULL FROM app.inbox_recovery WHERE decision_id=$1)
			AND (SELECT result='refused' AND finished_at IS NOT NULL FROM app.inbox_recovery WHERE decision_id=$2)
			FROM app.inbox_quarantine WHERE quarantine_id=$3`, unknown.ID, rec.ID, unknown.CaseID)

		retry := unknown
		retry.ID = uuid.New().String()
		if _, err := redrive.Run(subCtx, pool, retry, audit); !errors.Is(err, redrive.ErrDenied) {
			t.Fatalf("redrive mismatched audit outcome: %v, want ErrDenied", err)
		}
		verify(t, pool, `SELECT resolution_state='investigating'
			AND (SELECT result='refused' AND finished_at IS NOT NULL FROM app.inbox_recovery WHERE decision_id=$1)
			FROM app.inbox_quarantine WHERE quarantine_id=$2`, retry.ID, unknown.CaseID)

		discard := unknown
		discard.ID, discard.Action, discard.Budget, discard.Dependents, discard.Reason = uuid.New().String(), redrive.ActionDiscard, 0, "audit repaired", "mismatched audit entry confirmed"
		report, err := redrive.Run(subCtx, pool, discard, audit)
		check(t, err)
		if report.State != redrive.StateResolvedDiscarded {
			t.Fatalf("discard after conflict: %+v", report)
		}
	})
}

func TestRedriveContinuation(t *testing.T) {
	cluster, pool := provision(t, "projection")
	ctx := t.Context()
	admin := connectAdmin(t, cluster, "projection")
	store, err := projection.New(pool)
	check(t, err)
	h := redrive.Handler{Apply: store.Apply, Match: store.Match}
	d := delivery(t, 1)
	d.LogicalConsumer = "projection.orders"
	a := capture(t, pool, d, inbox.Missing)
	_, err = admin.Exec(ctx, "REVOKE USAGE ON SEQUENCE app.river_job_id_seq FROM projection_worker")
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		_, _ = admin.Exec(cleanCtx, "GRANT USAGE ON SEQUENCE app.river_job_id_seq TO projection_worker")
	})
	if _, err := redrive.Run(ctx, pool, a, h); !errors.Is(err, redrive.ErrRolledBack) {
		t.Fatal(err)
	}
	verify(t, pool, `SELECT resolution_state='investigating'
		AND NOT EXISTS (SELECT FROM app.inbox)
		AND NOT EXISTS (SELECT FROM app.projection)
		AND NOT EXISTS (SELECT FROM app.river_job)
		AND (SELECT result='rolled_back' FROM app.inbox_recovery WHERE decision_id=$1)
		FROM app.inbox_quarantine`, a.ID)
	_, err = admin.Exec(ctx, "GRANT USAGE ON SEQUENCE app.river_job_id_seq TO projection_worker")
	check(t, err)
	if _, err := redrive.Run(ctx, pool, a, h); !errors.Is(err, redrive.ErrDenied) {
		t.Fatalf("approval reused: %v", err)
	}
	a.ID = uuid.New().String()
	report, err := redrive.Run(ctx, pool, a, h)
	check(t, err)
	if report.State != redrive.StateResolvedRedriven || report.Starts != 2 {
		t.Fatalf("recovery: %+v", report)
	}
	d.Sequence++
	other := capture(t, pool, d, inbox.Exhausted)
	_, err = redrive.Run(ctx, pool, other, h)
	check(t, err)
	verify(t, pool, `SELECT (SELECT count(*)=1 FROM app.inbox)
		AND (SELECT count(*)=1 FROM app.projection)
		AND (SELECT count(*)=1 FROM app.river_job)
		AND (SELECT count(*)=2 FROM app.inbox_quarantine WHERE resolution_state='resolved_redriven')
		AND (SELECT count(*)=1 FROM app.projection_changes c JOIN app.river_job j ON j.id=c.publication_job_id
			WHERE c.event_id=$1 AND c.status='applied' AND c.continuation_id IS NOT NULL)`, report.EventID)
	d.Sequence++
	open := capture(t, pool, d, inbox.Exhausted)
	_, err = admin.Exec(ctx, `CREATE FUNCTION app.interrupt_commit() RETURNS trigger LANGUAGE plpgsql
		AS $$ BEGIN RAISE SQLSTATE '40003'; END $$;
		CREATE CONSTRAINT TRIGGER interrupt_commit AFTER UPDATE ON app.inbox_quarantine
		DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
		WHEN (NEW.resolution_state='resolved_redriven') EXECUTE FUNCTION app.interrupt_commit()`)
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		_, _ = admin.Exec(cleanCtx, `DROP TRIGGER IF EXISTS interrupt_commit ON app.inbox_quarantine; DROP FUNCTION IF EXISTS app.interrupt_commit()`)
	})
	if _, err := redrive.Run(ctx, pool, open, h); !errors.Is(err, inbox.ErrUncertain) {
		t.Fatalf("commit error: %v", err)
	}
	_, err = admin.Exec(ctx, "DELETE FROM app.river_job")
	check(t, err)
	open.ID, open.AttemptID, open.Action, open.Budget = uuid.New().String(), open.ID, redrive.ActionReconcile, 0
	if _, err := redrive.Run(ctx, pool, open, h); !errors.Is(err, inbox.ErrUncertain) {
		t.Fatalf("reconcile with a missing continuation: %v", err)
	}
	verify(t, pool, `SELECT resolution_state='outcome_unknown' AND redrive_id=$1
		AND (SELECT result='outcome_unknown' AND finished_at IS NULL FROM app.inbox_recovery WHERE decision_id=$1)
		AND NOT EXISTS (SELECT FROM app.inbox_recovery WHERE decision_id=$3)
		AND (SELECT count(*)=1 FROM app.inbox)
		AND NOT EXISTS (SELECT FROM app.river_job)
		FROM app.inbox_quarantine WHERE quarantine_id=$2`, open.AttemptID, open.CaseID, open.ID)
	a.ID, a.AttemptID, a.Action, a.Budget = uuid.New().String(), a.ID, redrive.ActionReconcile, 0
	if _, err := redrive.Run(ctx, pool, a, h); !errors.Is(err, inbox.ErrUncertain) {
		t.Fatalf("reconcile a closed case with a missing continuation: %v", err)
	}
	_, err = admin.Exec(ctx, `INSERT INTO app.river_job (id,kind,queue,args,max_attempts)
		SELECT publication_job_id,$1,$2,'[]'::jsonb,1 FROM app.projection_changes`, outbox.Kind, outbox.Queue)
	check(t, err)
	if _, err := redrive.Run(ctx, pool, open, h); !errors.Is(err, redrive.ErrDenied) {
		t.Fatalf("reconcile a malformed continuation: %v", err)
	}
	verify(t, pool, `SELECT resolution_state='investigating'
		AND (SELECT result='conflict' AND finished_at IS NOT NULL FROM app.inbox_recovery WHERE decision_id=$1)
		FROM app.inbox_quarantine WHERE quarantine_id=$2`, open.AttemptID, open.CaseID)
}
