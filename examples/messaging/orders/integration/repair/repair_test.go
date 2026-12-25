//go:build integration

package repair_test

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
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/examples/messaging/orders/integration"
	"example.com/backend/examples/messaging/orders/internal/repaircmd"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/platform/outbox/repair"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type crashWorker struct{ *relay.Worker }

func (*crashWorker) Middleware(*rivertype.JobRow) []rivertype.WorkerMiddleware {
	return []rivertype.WorkerMiddleware{river.WorkerMiddlewareFunc(func(context.Context, *rivertype.JobRow, func(context.Context) error) error {
		os.Exit(81)
		return nil
	})}
}

func registry(pool *pgxpool.Pool, publisher *jetstream.Client, mode string) *jobs.Registry {
	r := jobs.NewRegistry()
	rehearsal.RegisterExpiry(r, pool)
	w := &relay.Worker{
		Authorize: func(ctx context.Context, id int64, p outbox.PublishEventV1) error {
			return rehearsal.Check(ctx, pool, id, p)
		},
		Publish: func(ctx context.Context, stream string, m *nats.Msg) (*js.PubAck, error) {
			ack, err := publisher.Publish(ctx, stream, m)
			if mode == "accepted" && err == nil {
				os.Exit(82)
			}
			return ack, err
		},
	}
	if mode == "before" {
		jobs.Register(r, outbox.Queue, 1, &crashWorker{w})
	} else {
		jobs.Register(r, outbox.Queue, 1, w)
	}
	return r
}

func waitFor(t *testing.T, db *pgx.Conn, sql string, args ...any) {
	t.Helper()
	pgtest.AwaitSQL(t, db, 30*time.Second, 20*time.Millisecond, sql, args...)
}

func TestExhaustedPublicationRepair(t *testing.T) {
	if mode := os.Getenv("REPAIR_CRASH"); mode != "" {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		var cfg repaircmd.Config
		check(t, json.Unmarshal([]byte(os.Getenv("REPAIR_CONFIG")), &cfg))
		pool, err := postgres.NewWorkerPool(ctx, "orders", cfg.Postgres)
		check(t, err)
		publisher, err := jetstream.Open(ctx, cfg.JetStream)
		check(t, err)
		check(t, jobs.Run(ctx, pool, registry(pool, publisher, mode)))
		t.Fatal("crash point missed")
	}
	c := pgtest.Start(t)
	c.Provision(t, "../..", "orders", "app,worker")
	s := broker.Start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	workerCfg := c.Config("orders_worker")
	worker, err := postgres.NewWorkerPool(ctx, "orders", workerCfg)
	check(t, err)
	defer worker.Close()
	app, err := postgres.NewPool(ctx, "orders", c.Config("orders_app"))
	check(t, err)
	defer app.Close()
	db, err := pgx.Connect(ctx, c.AdminDSN("orders"))
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, stop := cleanupContext(t)
		defer stop()
		_ = db.Close(cleanCtx)
	})
	save := func() repaircmd.Approval {
		t.Helper()
		key := uuid.New().String()
		check(t, rehearsal.Save(ctx, app, key))
		a := repaircmd.Approval{
			ID: uuid.New().String(), State: "discarded", Attempt: 1, Actor: "dispatch",
			Action: "inspect", Reason: "final claim interrupted",
		}
		check(t, db.QueryRow(ctx, `SELECT publication_job_id, event_id::text FROM app.draft_request
			WHERE idempotency_key=$1`, key).Scan(&a.JobID, &a.EventID))
		_, err := db.Exec(ctx, "UPDATE app.river_job SET max_attempts=1 WHERE id=$1", a.JobID)
		check(t, err)
		return a
	}
	before, accepted := save(), save()
	childCfg, err := json.Marshal(repaircmd.Config{Postgres: workerCfg, JetStream: s.Config(broker.Publisher)})
	check(t, err)
	for _, step := range []struct {
		mode string
		code int
		job  int64
	}{
		{"before", 81, before.JobID}, {"accepted", 82, accepted.JobID},
	} {
		runCtx, stop := context.WithTimeout(ctx, 10*time.Second)
		child := exec.CommandContext(runCtx, os.Args[0], "-test.run=^TestExhaustedPublicationRepair$")
		child.Env = append(os.Environ(), "REPAIR_CRASH="+step.mode, "REPAIR_CONFIG="+string(childCfg))
		output, err := child.CombinedOutput()
		stop()
		exit, ok := errors.AsType[*exec.ExitError](err)
		if !ok || exit.ExitCode() != step.code {
			t.Fatalf("worker missed %s: %v %s", step.mode, err, output)
		}
		waitFor(t, db, "SELECT state='running' AND attempt=1 FROM app.river_job WHERE id=$1", step.job)
	}
	cancelled := save()
	cancelled.Attempt, cancelled.State = 0, "cancelled"
	_, err = db.Exec(ctx, "UPDATE app.river_job SET state='cancelled', finalized_at=now() WHERE id=$1", cancelled.JobID)
	check(t, err)
	_, err = db.Exec(ctx, "UPDATE app.river_job SET attempted_at=now()-interval '2 minutes' WHERE state='running'")
	check(t, err)
	publisher, err := jetstream.Open(ctx, s.Config(broker.Publisher))
	check(t, err)
	defer publisher.Conn.Close()
	workerCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- jobs.Run(workerCtx, worker, registry(worker, publisher, "")) }()
	defer func() { stop(); check(t, <-done) }()
	waitFor(t, db, "SELECT count(*)=2 FROM app.river_job WHERE state='discarded' AND attempt=1 AND kind=$1", outbox.Kind)
	dir := t.TempDir()
	cfg := repaircmd.Config{Postgres: workerCfg, JetStream: s.Config(broker.Recovery), Operator: "dispatch", ApprovalFile: dir + "/approval.json"}
	raw, err := json.Marshal(cfg)
	check(t, err)
	check(t, os.WriteFile(dir+"/config.json", raw, 0o600))
	build := exec.CommandContext(ctx, "go", "build", "-o", dir+"/repair", "../../cmd/orders-repair")
	build.Stderr = os.Stderr
	check(t, build.Run())
	invoke := func(a repaircmd.Approval, expected string) {
		t.Helper()
		data, err := json.Marshal(a)
		check(t, err)
		check(t, os.WriteFile(cfg.ApprovalFile, data, 0o600))
		cmd := exec.CommandContext(ctx, dir+"/repair", "-f", dir+"/config.json")
		out, err := cmd.CombinedOutput()
		failed := expected == ""
		if failed {
			expected = "publication repair unconfirmed, check authorization and decision history\n"
		}
		if failed != (err != nil) || (failed && string(out) != expected) ||
			!bytes.Contains(out, []byte(expected)) || bytes.Contains(out, []byte(a.EventID)) {
			t.Fatalf("repair %s: %v %s", a.Action, err, out)
		}
	}
	denied := before
	denied.Actor = "buyer"
	invoke(denied, "")
	denied.Actor, denied.Action = "dispatch", "cancel"
	invoke(denied, "")
	var binding []byte
	check(t, db.QueryRow(ctx, "SELECT publication_binding FROM app.draft_request WHERE publication_job_id=$1", before.JobID).Scan(&binding))
	_, err = db.Exec(ctx, "UPDATE app.draft_request SET publication_binding=$1 WHERE publication_job_id=$2", make([]byte, 32), before.JobID)
	check(t, err)
	invoke(before, "")
	_, err = db.Exec(ctx, "UPDATE app.draft_request SET publication_binding=$1 WHERE publication_job_id=$2", binding, before.JobID)
	check(t, err)
	invoke(before, "accepted_sequence=0")
	invoke(accepted, "accepted_sequence=1")
	diag := pgtest.DiagnosticReader(t, db, "outbox_orders.sql")
	var visible bool
	check(t, diag.QueryRow(ctx, `SELECT job_state='discarded' AND attempt=1 FROM diagnostics.outbox_orders
		WHERE job_id=$1 AND event_id=$2`, accepted.JobID, accepted.EventID).Scan(&visible))
	if !visible {
		t.Fatal("expected discarded Orders publication after inspect")
	}
	accepted.ID, accepted.Action, accepted.DependentOutcome = uuid.New().String(), "retry", "subscriber pending"
	invoke(accepted, "")
	accepted.ID, accepted.Action, accepted.DependentOutcome = uuid.New().String(), "dispose", "subscriber recovery owns sequence 1"
	invoke(accepted, "accepted_sequence=1")
	cancelled.Action, cancelled.DependentOutcome = "dispose", "owner accepted missing delivery"
	invoke(cancelled, "accepted_sequence=0")
	check(t, diag.QueryRow(ctx, `SELECT count(*)=1 AND bool_and(job_id=$1 AND event_id=$2)
		FROM diagnostics.outbox_orders`, before.JobID, before.EventID).Scan(&visible))
	if !visible {
		t.Fatal("expected only the undisposed order in the backlog")
	}
	cancelled.ID, cancelled.Action = uuid.New().String(), "retry"
	invoke(cancelled, "")
	before.Action, before.DependentOutcome = "retry", "subscriber pending and duplicate safe"
	invoke(before, "")
	interrupted := before
	interrupted.ID = uuid.New().String()
	evidence := checkRetryEvidence(t, ctx, db, cfg.JetStream, before, accepted, cancelled)
	conn, err := pgx.Connect(ctx, c.DSN("orders_worker"))
	check(t, err)
	defer func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		_ = conn.Close(cleanCtx)
	}()
	tx, err := conn.Begin(ctx)
	check(t, err)
	check(t, repaircmd.Record(ctx, tx, interrupted, evidence))
	check(t, conn.Close(ctx))
	waitFor(t, db, `SELECT state='discarded' AND NOT EXISTS
		(SELECT FROM app.publication_repair WHERE action='retry') FROM app.river_job WHERE id=$1`, before.JobID)
	before.ID = uuid.New().String()
	invoke(before, "accepted_sequence=0")
	waitFor(t, db, `SELECT j.state='completed' AND j.attempt=2 AND j.args->>'event_id'=$2
		AND j.metadata->'publication'->>'stream'='ORDERS' AND j.metadata->'publication'->>'sequence'='2'
		FROM app.river_job j WHERE j.id=$1`, before.JobID, before.EventID)
	check(t, diag.QueryRow(ctx, "SELECT EXISTS (SELECT FROM diagnostics.outbox_orders)").Scan(&visible))
	if visible {
		t.Fatal("completed or disposed order still in the backlog")
	}
	before.ID = uuid.New().String()
	invoke(before, "")
	waitFor(t, db, `SELECT count(*)=5 AND count(*) FILTER (WHERE action='retry')=1
		AND count(*) FILTER (WHERE action='dispose' AND dependent_outcome<>'' AND j.state=r.prior_state::app.river_job_state)=2
		FROM app.publication_repair r JOIN app.river_job j ON r.job_id=j.id JOIN app.draft_request d
		ON d.publication_job_id=r.job_id AND d.event_id=r.event_id AND d.publication_binding=r.binding`)
}

func checkRetryEvidence(t *testing.T, ctx context.Context, db *pgx.Conn, cfg jetstream.Config, before, accepted, cancelled repaircmd.Approval) repair.Evidence {
	t.Helper()
	reader, err := jetstream.Open(ctx, cfg)
	check(t, err)
	defer reader.Conn.Close()
	load := func(a repaircmd.Approval) outbox.PublishEventV1 {
		t.Helper()
		var pub outbox.PublishEventV1
		check(t, db.QueryRow(ctx, "SELECT args FROM app.river_job WHERE id=$1", a.JobID).Scan(&pub))
		return pub
	}
	inspect := func(pub outbox.PublishEventV1) repair.Evidence {
		t.Helper()
		e, err := repair.Inspect(ctx, reader.JS, pub)
		check(t, err)
		return e
	}
	pub := load(before)
	missing := inspect(pub)
	found := inspect(load(accepted))
	other := load(cancelled)
	unrelated := inspect(other)
	pub.Subject = "orders.changed.v1"
	changed := inspect(pub)
	if missing.Accepted != 0 || found.Accepted != 1 || unrelated.Accepted != 0 || changed.Accepted != 0 {
		t.Fatal("unexpected publication history")
	}
	client, err := enqueue.NewInserter()
	check(t, err)
	refuse := func(name string, job int64, evidence repair.Evidence, alter func(*repair.Case)) {
		t.Run(name, func(t *testing.T) {
			tx, err := db.Begin(ctx)
			check(t, err)
			defer func() { _ = postgres.Rollback(ctx, tx) }()
			c, err := repair.Lock(ctx, tx, job)
			check(t, err)
			if alter != nil {
				alter(&c)
			}
			if err := c.Retry(ctx, client, evidence); !errors.Is(err, repair.ErrIneligible) {
				t.Errorf("want retry ineligible, got %v", err)
			}
			var unchanged bool
			check(t, tx.QueryRow(ctx, `SELECT state='discarded' AND finalized_at IS NOT NULL AND attempt=1 AND max_attempts=1
				FROM app.river_job WHERE id=$1`, job).Scan(&unchanged))
			if !unchanged {
				t.Fatal("refusal changed the job or retry budget")
			}
		})
	}
	refuse("reconstructed", before.JobID, repair.Evidence{Created: missing.Created, First: missing.First, Last: missing.Last}, nil)
	refuse("different event", before.JobID, unrelated, nil)
	refuse("same event id different binding", before.JobID, changed, nil)
	refuse("substituted publication", before.JobID, unrelated, func(c *repair.Case) { c.Publication = other })
	refuse("changed locked headers", before.JobID, missing, func(c *repair.Case) { c.Publication.ImmutableAttributes["ce-type"][0] = "changed" })
	refuse("changed locked state", before.JobID, missing, func(c *repair.Case) { c.State = "cancelled" })
	refuse("changed locked attempt", before.JobID, missing, func(c *repair.Case) { c.Attempt++ })
	refuse("already accepted", accepted.JobID, found, nil)
	found.Accepted = 0
	refuse("cleared acceptance", accepted.JobID, found, nil)
	created, first, last := missing, missing, missing
	created.Created = created.Created.Add(time.Second)
	first.First++
	last.Last++
	refuse("changed generation", before.JobID, created, nil)
	refuse("changed first sequence", before.JobID, first, nil)
	refuse("changed last sequence", before.JobID, last, nil)
	return missing
}
