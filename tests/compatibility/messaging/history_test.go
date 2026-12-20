//go:build messaging

package messaging_test

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox"
	"example.com/backend/internal/platform/inbox/redrive"
	"example.com/backend/internal/platform/postgres"
	orders "example.com/backend/tests/adoption/testdata/messaging/services/orders/rehearsal"
	"example.com/backend/tests/adoption/testdata/messaging/services/projection"
	"example.com/backend/tests/fixtures/pgtest"
)

const (
	shop     = "../../adoption/testdata/messaging"
	logical  = "projection.orders"
	oldEvent = "019b9523-d718-7871-9e50-8abedb47bcb7"
)

func read(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	check(t, err)
	return data
}

func stage(t *testing.T, owner string) string {
	t.Helper()
	root := t.TempDir()
	path := "/services/" + owner
	check(t, os.CopyFS(root+path+"/migrations", os.DirFS(shop+path+"/migrations")))
	check(t, os.WriteFile(root+path+"/postgres.json", read(t, shop+path+"/postgres.json"), 0600))
	return root
}

func expand(t *testing.T, c *pgtest.Cluster) {
	root := stage(t, "orders")
	script := "00004_review.sql"
	check(t, os.WriteFile(root+"/services/orders/migrations/"+script, read(t, "testdata/"+script), 0600))
	out, err := c.Migration(t, root, "orders").CombinedOutput()
	if err != nil || string(out) != "applied=1\n" {
		t.Fatalf("expand orders: %v %s", err, out)
	}
	out, err = c.Migration(t, shop, "projection").CombinedOutput()
	if err != nil || string(out) != "applied=2\n" {
		t.Fatalf("expand projection: %v %s", err, out)
	}
	assert(t, inspect(t, c, "projection"), `SELECT indisvalid AND indisready FROM pg_index
		WHERE indexrelid='app.projection_changes_pending'::regclass
		AND indrelid='app.projection_changes'::regclass`)
}

func previousHistory(t *testing.T, c *pgtest.Cluster, store orders.Store) {
	root := stage(t, "projection")
	check(t, os.Remove(root+"/services/projection/migrations/00004_redrive.sql"))
	check(t, os.Remove(root+"/services/projection/migrations/00005_pending.sql"))
	c.Provision(t, root, "projection", "worker")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	_, err := store.Pool.Exec(ctx, string(read(t, "testdata/previous.sql")), pgx.QueryExecModeSimpleProtocol,
		string(read(t, "../jobs/publish_event_v1.json")), string(read(t, "../jobs/order_draft_expiry_v1.json")))
	check(t, err)

	pool, err := postgres.NewWorkerPool(ctx, "projection", c.Config("projection_worker"))
	check(t, err)
	defer pool.Close()
	s, err := projection.New(pool)
	check(t, err)
	var events map[string]event.Message
	check(t, json.Unmarshal(read(t, "../events/drafted.json"), &events))
	d := inbox.Delivery{LogicalConsumer: logical, Stream: "ORDERS", Generation: "previous", Sequence: 1, Message: events["legacy"]}
	check(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		return inbox.CaptureTx(ctx, tx, d, inbox.Missing)
	}))
	d.Sequence, d.Message = 2, event.Message{}
	check(t, json.Unmarshal(read(t, "testdata/amended.json"), &d.Message))
	check(t, inbox.Process(ctx, pool, d, s.Apply))
	db := inspect(t, c, "projection")
	assert(t, db, `SELECT (SELECT expected_predecessor=1 FROM app.pending_event)
		AND (SELECT original_payload=$1 AND resolution_state='investigating' FROM app.inbox_quarantine)
		AND NOT EXISTS (SELECT FROM app.inbox) AND NOT EXISTS (SELECT FROM app.river_job)`, events["legacy"].Data)
}

func replayPrevious(t *testing.T, store orders.Store) {
	req := orders.Request{
		TenantID: "10000000-0000-4000-8000-000000000001", PrincipalID: "20000000-0000-4000-8000-000000000001",
		Key:    "30000000-0000-4000-8000-000000000001",
		Intent: orders.Intent{ProductID: "019b9523-d560-7231-bfb1-c51e4fb513f5", Quantity: 2, AmountMinor: 100, Currency: "USD", OfferRevision: 7},
	}
	got, err := store.Lookup(t.Context(), req)
	check(t, err)
	if got.Intent != req.Intent || got.DraftID != "019b9523-bb75-7370-be43-7d3fe8c3ae37" ||
		got.Status != "draft" || got.Revision != 1 || got.ExpiresAt.Format(time.RFC3339Nano) != "2026-12-20T13:00:45Z" {
		t.Fatal("old 201 no longer replays after expiry")
	}
}

func replayCurrent(t *testing.T, c *pgtest.Cluster, key string, want orders.Response) {
	db, err := pgx.Connect(t.Context(), c.DSN("orders_app"))
	check(t, err)
	defer db.Close(t.Context())
	assert(t, db, `SELECT comparison_version=1 AND response_version=1 AND http_status=201
			AND operation='create_draft' AND response->>'status'='draft' AND response->>'revision'='1'
			AND response->>'draftId'=$2 AND (response->>'expiresAt')::timestamptz=$3
			AND intent='{"productId":"00000000-0000-4000-8000-000000000001","quantity":1,"amountMinor":100,"currency":"USD","offerRevision":7}'::jsonb
			AND response @> intent AND draft_id::text=$2
		FROM app.draft_request WHERE tenant_id='10000000-0000-4000-8000-000000000001'
			AND principal_id='20000000-0000-4000-8000-000000000001' AND idempotency_key=$1`,
		key, want.DraftID, want.ExpiresAt)
}

func recoverPrevious(t *testing.T, c *pgtest.Cluster) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(ctx, "projection", c.Config("projection_worker"))
	check(t, err)
	defer pool.Close()
	s, err := projection.New(pool)
	check(t, err)
	var id string
	check(t, pool.QueryRow(ctx, "SELECT quarantine_id::text FROM app.inbox_quarantine").Scan(&id))
	approval := redrive.Approval{ID: uuid.NewString(), CaseID: id, Consumer: logical,
		Actor: "operator", Action: "redrive", Reason: "restore predecessor", Budget: 1}
	_, err = redrive.Run(ctx, pool, approval, redrive.Handler{Apply: s.Apply, Match: s.Match})
	check(t, err)
	ok, err := s.Repair(ctx, logical)
	check(t, err)
	if !ok {
		t.Fatal("pending successor lost across expansion")
	}
	var events map[string]event.Message
	check(t, json.Unmarshal(read(t, "../events/drafted.json"), &events))
	legacy := events["legacy"]
	headers, err := event.MarshalHeader(legacy.Header)
	check(t, err)
	assert(t, inspect(t, c, "projection"), `SELECT q.original_payload=$1 AND q.original_headers=$2
		AND i.ce_time_raw='2026-12-19T13:14:15.876543000Z'
		AND (SELECT count(*) FROM app.inbox)=2 AND (SELECT count(*) FROM app.river_job)=2
		AND NOT EXISTS (SELECT FROM app.pending_event)
		FROM app.inbox_quarantine q JOIN app.inbox i USING (logical_consumer,event_id)`, legacy.Data, headers)
}
