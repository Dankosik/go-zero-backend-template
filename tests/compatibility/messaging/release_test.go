//go:build messaging

package messaging_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/outbox"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/platform/outbox/repair"
	"example.com/backend/internal/platform/postgres"
	orders "example.com/backend/tests/adoption/testdata/messaging/services/orders/rehearsal"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func inspect(t *testing.T, c *pgtest.Cluster, owner string) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(t.Context(), c.AdminDSN(owner))
	check(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

func condition(t *testing.T, db *pgx.Conn, sql string, args ...any) bool {
	t.Helper()
	var ok bool
	check(t, db.QueryRow(t.Context(), sql, args...).Scan(&ok))
	return ok
}

func assert(t *testing.T, db *pgx.Conn, sql string, args ...any) {
	t.Helper()
	if !condition(t, db, sql, args...) {
		t.Fatalf("unexpected state: %s", sql)
	}
}

func await(t *testing.T, db *pgx.Conn, sql string, args ...any) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !condition(t, db, sql, args...) {
		if time.Now().After(deadline) {
			t.Fatalf("state did not converge: %s", sql)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func leader(t *testing.T, db *pgx.Conn) string {
	t.Helper()
	await(t, db, "SELECT EXISTS(SELECT FROM app.river_leader WHERE expires_at>now())")
	var id string
	check(t, db.QueryRow(t.Context(), "SELECT leader_id FROM app.river_leader").Scan(&id))
	return id
}

type review struct {
	EventID string `json:"event_id"`
}

func (review) Kind() string { return "fixture_draft_review_v1" }

type reviewer struct {
	river.WorkerDefaults[review]
	pool *pgxpool.Pool
}

func (r *reviewer) Work(ctx context.Context, job *river.Job[review]) error {
	_, err := r.pool.Exec(ctx, "INSERT INTO app.draft_review(event_id) VALUES ($1) ON CONFLICT DO NOTHING", job.Args.EventID)
	return err
}

func registry(pool *pgxpool.Pool, publisher *jetstream.Client) *jobs.Registry {
	r := relayRegistry(pool, publisher)
	orders.RegisterExpiry(r, pool)
	return r
}

func relayRegistry(pool *pgxpool.Pool, publisher *jetstream.Client) *jobs.Registry {
	r := jobs.NewRegistry()
	jobs.Register(r, outbox.Queue, 2, &relay.Worker{
		Publish: publisher.Publish,
		Authorize: func(ctx context.Context, id int64, pub outbox.PublishEventV1) error {
			return orders.Check(ctx, pool, id, pub)
		},
	})
	return r
}

func candidate(t *testing.T, db *pgx.Conn, pool *pgxpool.Pool, publisher *jetstream.Client) (string, func()) {
	r := registry(pool, publisher)
	jobs.Register(r, "default", 2, &reviewer{pool: pool})
	return elect(t, db, pool, r)
}

func elect(t *testing.T, db *pgx.Conn, pool *pgxpool.Pool, r *jobs.Registry) (string, func()) {
	t.Helper()
	await(t, db, "SELECT NOT EXISTS(SELECT FROM app.river_leader)")
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- jobs.Run(ctx, pool, r) }()
	stop := sync.OnceFunc(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("candidate worker stopped: %v", err)
		}
	})
	t.Cleanup(stop)
	return leader(t, db), stop
}

func previous(t *testing.T, c *pgtest.Cluster, b *broker.Server) func(context.Context) *exec.Cmd {
	dir := t.TempDir()
	path := dir + "/orders-worker"
	cmd := exec.CommandContext(t.Context(), "go", "build", "-mod=readonly", "-o", path, shop+"/services/orders/cmd/orders-worker")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build synthetic predecessor: %v %s", err, out)
	}
	cfg, err := json.Marshal(map[string]any{"Postgres": c.Config("orders_worker"), "JetStream": b.Config(broker.Publisher)})
	check(t, err)
	check(t, os.WriteFile(path+".json", cfg, 0600))
	return func(ctx context.Context) *exec.Cmd {
		return exec.CommandContext(ctx, path, "-f", path+".json")
	}
}

func launch(t *testing.T, cmd *exec.Cmd) func() {
	check(t, cmd.Start())
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	return func() {
		check(t, cmd.Process.Signal(os.Interrupt))
		check(t, cmd.Wait())
	}
}

func writeReview(t *testing.T, store orders.Store, db, projection *pgx.Conn, candidateID string, stop func()) bool {
	if !condition(t, db, `SELECT EXISTS (SELECT FROM app.river_leader WHERE leader_id=$1 AND expires_at>now())
		AND EXISTS (SELECT FROM app.river_job WHERE kind='publish_event_v1' AND state='completed')
		AND EXISTS (SELECT FROM app.river_job WHERE kind='order_draft_expiry_v1' AND state='completed')`, candidateID) ||
		!condition(t, projection, `SELECT EXISTS (SELECT FROM app.inbox_recovery WHERE action='redrive' AND result='applied')
			AND EXISTS (SELECT FROM app.inbox_quarantine WHERE resolution_state='resolved_redriven')
			AND EXISTS (SELECT FROM app.projection WHERE revision=2 AND quantity=3)
			AND NOT EXISTS (SELECT FROM app.pending_event)`) {
		assert(t, db, "SELECT NOT EXISTS(SELECT FROM app.river_job WHERE kind=$1)", review{}.Kind())
		return false
	}
	ctx := t.Context()
	check(t, pgx.BeginFunc(ctx, store.Pool, func(tx pgx.Tx) error {
		if _, err := store.Inserter.InsertTx(ctx, tx, review{EventID: oldEvent}, nil); err != nil {
			return err
		}
		stop()
		return nil
	}))
	return true
}

func verifyStream(t *testing.T, b *broker.Server, db *pgx.Conn, current string) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	reader, err := jetstream.Open(ctx, b.Config(broker.Recovery))
	check(t, err)
	defer reader.Conn.Close()
	var previous, next outbox.PublishEventV1
	check(t, json.Unmarshal(read(t, "../jobs/publish_event_v1.json"), &previous))
	check(t, db.QueryRow(ctx, `SELECT j.args FROM app.draft_request d JOIN app.river_job j
		ON j.id=d.publication_job_id WHERE d.draft_id=$1`, current).Scan(&next))
	for i, pub := range []outbox.PublishEventV1{previous, next} {
		proof, err := repair.Inspect(ctx, reader.JS, pub)
		check(t, err)
		if proof.Accepted != uint64(i+1) || proof.Last != 2 || pub.Destination != "ORDERS" || pub.Subject != "orders.drafted.v1" {
			t.Fatalf("publication %d missing from original route", i+1)
		}
	}
}

func TestMixedMessagingReleases(t *testing.T) {
	c := pgtest.Start(t)
	c.Provision(t, shop, "orders", "app,worker")
	b := broker.Start(t)
	prior := previous(t, c, b)
	db := inspect(t, c, "orders")
	stopPrevious := launch(t, prior(t.Context()))
	originalID := leader(t, db)
	stopPrevious()

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	app, err := postgres.NewPool(ctx, "orders", c.Config("orders_app"))
	check(t, err)
	t.Cleanup(app.Close)
	client, err := enqueue.NewInserter()
	check(t, err)
	store := orders.Store{Pool: app, Inserter: client}
	previousHistory(t, c, store)
	expand(t, c)
	projection := inspect(t, c, "projection")
	replayPrevious(t, store)
	worker, err := postgres.NewWorkerPool(ctx, "orders", c.Config("orders_worker"))
	check(t, err)
	t.Cleanup(worker.Close)
	publisher, err := jetstream.Open(ctx, b.Config(broker.Publisher))
	check(t, err)
	t.Cleanup(publisher.Conn.Close)
	partial, stopPartial := context.WithTimeout(ctx, 5*time.Second)
	defer stopPartial()
	if err := jobs.Run(partial, worker, relayRegistry(worker, publisher)); !errors.Is(err, jobs.ErrUnknownKind) {
		t.Fatalf("relay without retained expiry registration returned %v", err)
	}
	assert(t, db, `SELECT count(*)=2 AND bool_and(attempt=0 AND state='available')
		AND NOT EXISTS (SELECT FROM app.river_leader) FROM app.river_job`)
	candidateID, stop := candidate(t, db, worker, publisher)
	await(t, db, `SELECT (SELECT count(*) FROM app.river_job WHERE state='completed')=2
		AND EXISTS (SELECT FROM app.order_draft WHERE status='expired' AND revision=5)
		AND EXISTS (SELECT FROM app.river_job WHERE metadata->'publication'->>'stream'='ORDERS'
			AND args->>'event_id'=$1 AND args->'immutable_attributes'->'ce-time'->>0='2026-12-20T12:30:45.123456789Z')`, oldEvent)
	if originalID == candidateID || writeReview(t, store, db, projection, candidateID, stop) {
		t.Fatal("leader did not turn over or writers enabled before subscriber recovery")
	}
	stop()

	req := orders.Request{TenantID: "10000000-0000-4000-8000-000000000001", PrincipalID: "20000000-0000-4000-8000-000000000001",
		Key:    "30000000-0000-4000-8000-000000000002",
		Intent: orders.Intent{ProductID: "00000000-0000-4000-8000-000000000001", Quantity: 1, AmountMinor: 100, Currency: "USD", OfferRevision: 7}}
	saved, err := store.Save(ctx, req, func() bool { return true })
	check(t, err)
	stopPrevious = launch(t, prior(t.Context()))
	rollbackID := leader(t, db)
	await(t, db, `SELECT EXISTS (SELECT FROM app.draft_request d JOIN app.river_job j ON j.id=d.publication_job_id
		WHERE d.draft_id=$1 AND j.state='completed' AND j.args->>'event_id'=d.event_id::text
		AND j.metadata->'publication'->>'stream'='ORDERS')`, saved.DraftID)
	replayCurrent(t, c, req.Key, saved)
	verifyStream(t, b, db, saved.DraftID)
	recoverPrevious(t, c)
	if rollbackID == candidateID || writeReview(t, store, db, projection, candidateID, stopPrevious) {
		t.Fatal("retired candidate allowed a new kind under the predecessor")
	}
	stopPrevious()

	candidateID, stop = candidate(t, db, worker, publisher)
	if !writeReview(t, store, db, projection, candidateID, stop) {
		t.Fatal("new leader and recovered subscriber did not qualify")
	}
	blocked, end := context.WithTimeout(ctx, 10*time.Second)
	defer end()
	if err := jobs.Run(blocked, worker, registry(worker, publisher)); !errors.Is(err, jobs.ErrUnknownKind) {
		t.Fatalf("old registry accepted incompatible history: %v", err)
	}
	err = prior(blocked).Run()
	if exit, ok := errors.AsType[*exec.ExitError](err); !ok || exit.ExitCode() != 1 || blocked.Err() != nil {
		t.Fatalf("old executable did not reject rollback: %v", err)
	}
	assert(t, inspect(t, c, "orders"), `SELECT NOT EXISTS(SELECT FROM app.river_leader)
		AND NOT EXISTS(SELECT FROM app.draft_review)
		AND EXISTS(SELECT FROM app.river_job WHERE kind=$1 AND attempt=0 AND state='available')`, review{}.Kind())
	_, stop = candidate(t, db, worker, publisher)
	await(t, db, `SELECT EXISTS (SELECT FROM app.draft_review WHERE event_id=$1)
		AND EXISTS (SELECT FROM app.river_job WHERE kind=$2 AND state='completed' AND attempt=1)
		AND EXISTS (SELECT FROM migrations.release_file WHERE name='00004_review.sql')`, oldEvent, review{}.Kind())
	stop()
	replayPrevious(t, store)
	replayCurrent(t, c, req.Key, saved)
}
