//go:build messaging

package messaging_test

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"gopkg.in/yaml.v2"

	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/outbox"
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

func TestRetainedMessagingHistory(t *testing.T) {
	c := pgtest.Start(t)
	c.Provision(t, shop, "orders", "app,worker")
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	app, err := postgres.NewPool(ctx, "orders", c.Config("orders_app"))
	check(t, err)
	defer app.Close()
	store := orders.Store{Pool: app}
	previousHistory(t, c, store)
	expand(t, c)
	replayPrevious(t, store)

	dir := t.TempDir()
	const commands = shop + "/services/orders/cmd/"
	build := exec.CommandContext(ctx, "go", "build", "-mod=readonly", "-o", dir, commands+"orders-jobs", commands+"orders-worker")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build Orders readers: %v %s", err, out)
	}
	db := inspect(t, c, "orders")
	cfg := map[string]any{"Postgres": c.Config("orders_worker")}
	run := func(name, sql string) {
		t.Helper()
		path := dir + "/" + name
		data, err := yaml.Marshal(cfg)
		check(t, err)
		check(t, os.WriteFile(path+".yaml", data, 0600))
		cmd := exec.CommandContext(ctx, path, "-f", path+".yaml")
		cmd.Stderr = os.Stderr
		check(t, cmd.Start())
		defer func() {
			if cmd.ProcessState == nil {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
			}
		}()
		await(t, db, sql, oldEvent)
		check(t, cmd.Process.Signal(os.Interrupt))
		check(t, cmd.Wait())
	}
	run("orders-jobs", `SELECT EXISTS (SELECT FROM app.order_draft WHERE status='expired' AND revision=5)
		AND EXISTS (SELECT FROM app.river_job WHERE kind='order_draft_expiry_v1' AND state='completed')
		AND EXISTS (SELECT FROM app.river_job WHERE args->>'event_id'=$1 AND state='available' AND attempt=0)`)
	b := broker.Start(t)
	cfg["JetStream"] = b.Config(broker.Publisher)
	run("orders-worker", `SELECT (SELECT count(*) FROM app.river_job WHERE state='completed')=2
		AND EXISTS (SELECT FROM app.river_job WHERE metadata->'publication'->>'stream'='ORDERS'
			AND args->>'event_id'=$1 AND args->'immutable_attributes'->'ce-time'->>0='2026-12-20T12:30:45.123456789Z')`)

	reader, err := jetstream.Open(ctx, b.Config(broker.Recovery))
	check(t, err)
	defer reader.Conn.Close()
	var pub outbox.PublishEventV1
	check(t, json.Unmarshal(read(t, "../jobs/publish_event_v1.json"), &pub))
	proof, err := repair.Inspect(ctx, reader.JS, pub)
	check(t, err)
	if proof.Accepted != 1 || proof.Last != 1 || pub.Destination != "ORDERS" || pub.Subject != "orders.drafted.v1" {
		t.Fatal("retained publication missing from original route")
	}
	recoverPrevious(t, c)
	replayPrevious(t, store)
}
