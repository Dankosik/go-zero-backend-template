//go:build integration

package redrive_test

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/inbox/redrive"
	"example.com/backend/tests/fixtures/pgtest"
)

type barrier struct {
	stage    string
	admitted bool
}

func (b *barrier) pause() {
	b.stage = ""
	_, _ = os.Stdout.Write([]byte{'!'})
	_, _ = io.ReadFull(os.Stdin, make([]byte, 1))
}

func (b *barrier) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if b.admitted && b.stage == "commit" && strings.EqualFold(data.SQL, "commit") {
		b.pause()
	}
	return ctx
}

func (b *barrier) TraceQueryEnd(_ context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	if data.Err != nil {
		return
	}
	switch data.CommandTag.String() {
	case "COMMIT":
		b.admitted = true
		if b.stage == "admitted" {
			b.pause()
		}
	case "ROLLBACK":
		if b.admitted && b.stage == "rollback" {
			b.pause()
		}
	}
}

type childConfig struct {
	DSN      string           `json:"dsn"`
	Approval redrive.Approval `json:"approval"`
}

func child(t *testing.T, stage string) {
	var c childConfig
	check(t, json.UnmarshalDecode(jsontext.NewDecoder(os.Stdin), &c))
	config, err := pgxpool.ParseConfig(c.DSN)
	check(t, err)
	config.ConnConfig.Tracer = &barrier{stage: stage}
	pool, err := pgxpool.NewWithConfig(t.Context(), config)
	check(t, err)
	defer pool.Close()
	if _, err := redrive.Run(t.Context(), pool, c.Approval, audit); !errors.Is(err, inbox.ErrUncertain) {
		t.Fatalf("unexpected recovery result: %v", err)
	}
}

func interrupt(t *testing.T, cluster *pgtest.Cluster, a redrive.Approval, stage string, whilePaused func()) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestRedriveInterruption$")
	cmd.Env = append(os.Environ(), "TEST_REDRIVE_STOP="+stage)
	in, err := cmd.StdinPipe()
	check(t, err)
	out, err := cmd.StdoutPipe()
	check(t, err)
	dsn, err := url.Parse(cluster.DSN("audit_worker"))
	check(t, err)
	var gate *pgtest.Gate
	if stage == "commit" {
		gate = cluster.Gate(t, "audit_worker")
		dsn.Host = gate.Config.Address
	}
	check(t, cmd.Start())
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	check(t, json.MarshalEncode(jsontext.NewEncoder(in), childConfig{DSN: dsn.String(), Approval: a}))
	var signal [1]byte
	_, err = io.ReadFull(out, signal[:])
	if err != nil || signal[0] != '!' {
		t.Fatalf("missed %s barrier", stage)
	}
	if gate != nil {
		gate.Hold()
		_, err = in.Write([]byte{1})
		check(t, err)
		gate.Wait(t)
	}
	if whilePaused != nil {
		whilePaused()
		_, err = in.Write([]byte{1})
		check(t, err)
		check(t, cmd.Wait())
		return
	}
	check(t, cmd.Process.Kill())
	if cmd.Wait() == nil {
		t.Fatalf("missed process death at %s", stage)
	}
	if status, ok := cmd.ProcessState.Sys().(syscall.WaitStatus); !ok || status.Signal() != syscall.SIGKILL {
		t.Fatalf("missed process death at %s", stage)
	}
}

func reconcile(t *testing.T, pool *pgxpool.Pool, a redrive.Approval) redrive.Report {
	t.Helper()
	a.Action, a.AttemptID, a.ID, a.Budget = "reconcile", a.ID, uuid.New().String(), 0
	r, err := redrive.Run(t.Context(), pool, a, audit)
	check(t, err)
	return r
}

func TestRedriveInterruption(t *testing.T) {
	if stage := os.Getenv("TEST_REDRIVE_STOP"); stage != "" {
		child(t, stage)
		return
	}
	cluster, pool := provision(t, "audit")
	ctx := t.Context()
	admin, err := pgx.Connect(ctx, cluster.AdminDSN("audit"))
	check(t, err)
	defer admin.Close(ctx)
	execSQL := func(sql string) {
		t.Helper()
		_, err := admin.Exec(ctx, sql)
		check(t, err)
	}
	d := delivery(t, 1)
	a := capture(t, pool, d, inbox.Missing)
	a.Budget = 3
	for i, stage := range []string{"admitted", "rollback", "commit"} {
		a.ID = uuid.New().String()
		if stage == "rollback" {
			execSQL("REVOKE INSERT ON app.audit_entry FROM audit_worker")
		}
		interrupt(t, cluster, a, stage, nil)
		if stage == "rollback" {
			execSQL("GRANT INSERT ON app.audit_entry TO audit_worker")
		}
		if stage != "commit" {
			verify(t, pool, `SELECT resolution_state='redrive_requested' AND redrive_id=$1
				AND NOT EXISTS (SELECT FROM app.inbox)
				AND NOT EXISTS (SELECT FROM app.audit_entry)
				AND (SELECT result='started' AND finished_at IS NULL FROM app.inbox_recovery WHERE decision_id=$1)
				FROM app.inbox_quarantine`, a.ID)
			other := a
			other.Actor, other.ID = "second", uuid.New().String()
			if _, err := redrive.Run(ctx, pool, other, audit); !errors.Is(err, redrive.ErrDenied) {
				t.Fatalf("stole interrupted attempt: %v", err)
			}
		} else {
			verify(t, pool, `SELECT q.resolution_state='resolved_redriven' AND q.redrive_id=$1 AND q.original_payload=$2
				AND i.payload_sha256=q.payload_sha256 AND i.event_id=$3 AND i.ce_time_raw=$4
				AND (SELECT result='applied' FROM app.inbox_recovery WHERE decision_id=$1)
				FROM app.inbox_quarantine q JOIN app.inbox i USING (logical_consumer,event_id)
				JOIN app.audit_entry USING (logical_consumer,event_id)`, a.ID, d.Message.Data, d.Message.Header["ce-id"][0], d.Message.Header["ce-time"][0])
		}
		report := reconcile(t, pool, a)
		if report.Starts != int64(i+1) || (stage == "commit") != (report.State == "resolved_redriven") {
			t.Fatalf("after %s: %+v", stage, report)
		}
	}
	d.Sequence = 2
	duplicate := capture(t, pool, d, inbox.Exhausted)
	_, err = redrive.Run(ctx, pool, duplicate, audit)
	check(t, err)
	verify(t, pool, `SELECT count(*)=1 AND bool_and(logical_consumer=$1) FROM app.audit_entry`, d.LogicalConsumer)
	t.Run("stale failure", func(t *testing.T) {
		other := capture(t, pool, delivery(t, 3), inbox.Missing)
		execSQL("REVOKE INSERT ON app.audit_entry FROM audit_worker")
		interrupt(t, cluster, other, "rollback", func() {
			execSQL("GRANT INSERT ON app.audit_entry TO audit_worker")
			reconcile(t, pool, other)
			other.ID = uuid.New().String()
			_, err := redrive.Run(ctx, pool, other, audit)
			check(t, err)
		})
		verify(t, pool, `SELECT resolution_state='resolved_redriven' AND redrive_id=$1 FROM app.inbox_quarantine WHERE quarantine_id=$2`, other.ID, other.CaseID)
	})
	t.Run("strict budget", func(t *testing.T) {
		other := capture(t, pool, delivery(t, 4), inbox.Missing)
		other.Budget = 1
		interrupt(t, cluster, other, "admitted", nil)
		reconcile(t, pool, other)
		for _, b := range []int64{1, 2} {
			other.ID, other.Budget = uuid.New().String(), b
			if _, err := redrive.Run(ctx, pool, other, audit); !errors.Is(err, redrive.ErrDenied) {
				t.Fatalf("budget bypassed: %v", err)
			}
		}
	})
	t.Run("two operators", func(t *testing.T) {
		a := capture(t, pool, delivery(t, 5), inbox.Missing)
		start := make(chan struct{})
		results := make(chan error, 2)
		for _, actor := range []string{"first", "second"} {
			other := a
			other.Actor, other.ID = actor, uuid.New().String()
			go func() {
				<-start
				_, err := redrive.Run(ctx, pool, other, audit)
				results <- err
			}()
		}
		close(start)
		first, second := <-results, <-results
		if (first != nil || !errors.Is(second, redrive.ErrDenied)) && (second != nil || !errors.Is(first, redrive.ErrDenied)) {
			t.Fatalf("operators: %v %v", first, second)
		}
		verify(t, pool, `SELECT count(*) FILTER(WHERE result='applied')=1 AND count(*) FILTER(WHERE result='refused')=1
			FROM app.inbox_recovery WHERE quarantine_id=$1`, a.CaseID)
	})
	t.Run("late identity conflict", func(t *testing.T) {
		d := delivery(t, 6)
		a := capture(t, pool, d, inbox.Missing)
		interrupt(t, cluster, a, "admitted", nil)
		d.Sequence++
		d.Message.Header["ce-time"] = []string{"2026-02-01T04:05:06.123456Z"}
		check(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error { return audit.Apply(ctx, tx, d) }))
		a.Action, a.AttemptID, a.ID, a.Budget = "reconcile", a.ID, uuid.New().String(), 0
		if _, err := redrive.Run(ctx, pool, a, audit); !errors.Is(err, redrive.ErrDenied) {
			t.Fatalf("conflicting receipt: %v", err)
		}
		verify(t, pool, `SELECT resolution_state='investigating'
			AND (SELECT result='conflict' FROM app.inbox_recovery WHERE decision_id=$1)
			FROM app.inbox_quarantine WHERE quarantine_id=$2`, a.AttemptID, a.CaseID)
		a.Action, a.AttemptID, a.ID, a.Budget = "redrive", "", uuid.New().String(), 2
		if _, err := redrive.Run(ctx, pool, a, audit); !errors.Is(err, redrive.ErrDenied) {
			t.Fatalf("replayed conflict: %v", err)
		}
		a.Action, a.ID, a.Budget, a.Dependents = "discard", uuid.New().String(), 0, "producer retained original"
		report, err := redrive.Run(ctx, pool, a, audit)
		check(t, err)
		if report.Starts != 1 || report.State != "resolved_discarded" {
			t.Fatalf("lost conflicted attempt: %+v", report)
		}
	})
	t.Run("missing decision history", func(t *testing.T) {
		a := capture(t, pool, delivery(t, 8), inbox.Missing)
		_, err := redrive.Run(ctx, pool, a, audit)
		check(t, err)
		_, err = admin.Exec(ctx, "DELETE FROM app.inbox_recovery WHERE decision_id=$1", a.ID)
		check(t, err)
		a.Action, a.AttemptID, a.ID, a.Budget = "reconcile", a.ID, uuid.New().String(), 0
		if _, err := redrive.Run(ctx, pool, a, audit); !errors.Is(err, inbox.ErrUncertain) {
			t.Fatalf("missing attempt: %v", err)
		}
	})
}
