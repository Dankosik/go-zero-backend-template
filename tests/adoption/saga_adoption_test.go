//go:build integration

package adoption_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/tests/fixtures/adoptiontest"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func TestInventoryPaymentsSagaAdoption(t *testing.T) {
	t.Parallel()
	root, err := filepath.Abs("../..")
	check(t, err)
	dir := t.TempDir()
	binDir := t.TempDir()

	for _, file := range []string{"LICENSE", "go.mod", "go.sum", "deploy/postgres.sql"} {
		write(t, filepath.Join(dir, file), read(t, filepath.Join(root, file)))
	}
	platformDirs := []string{
		"endpoint", "event", "idempotency", "inbox/consume", "inbox/runner",
		"jetstream", "jobs", "outbox/record", "outbox/relay", "pgapi", "postgres",
		"regfile", "runtime", "secretfile", "telemetry", "tlsroots", "web", "worker",
	}
	for _, rel := range platformDirs {
		adoptiontest.CopyTreeSkipTests(t, filepath.Join(root, "internal", "platform", rel), filepath.Join(dir, "internal", "platform", rel), nil)
	}
	adoptiontest.CopyTreeSkip(t, filepath.Join(root, "examples", "inventory"), filepath.Join(dir, "services", "inventory"), map[string]bool{
		"integration": true,
	})
	adoptiontest.CopyTreeSkip(t, filepath.Join(root, "examples", "payments"), filepath.Join(dir, "services", "payments"), map[string]bool{
		"integration": true,
	})
	rewriteProduct(t, dir,
		pathRewrite{old: "example.com/backend/examples/inventory", new: "example.org/acme/services/inventory"},
		pathRewrite{old: "example.com/backend/examples/payments", new: "example.org/acme/services/payments"},
	)

	paymentDir := filepath.Join(dir, "services", "payments")
	regenerateOpenAPI(t, root, paymentDir)
	regenerateProto(t, filepath.Join(paymentDir, "events"), "api/events", "gen")
	run(t, dir, "go", "mod", "tidy")
	assertNoTemplateReferences(t, dir)
	adoptiontest.Product(t, dir, "golang.org/x/oauth2")
	run(t, dir, "go", "mod", "verify")

	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-race", "-count=1", "./services/..."},
		adoptiontest.RequiredTest{Package: "example.org/acme/services/inventory/internal/stock", Test: "TestValidReasonRejectsTimeoutAndWrongOutcome"},
		adoptiontest.RequiredTest{Package: "example.org/acme/services/payments/events/outcome", Test: "TestEncodeRoundTrip"},
		adoptiontest.RequiredTest{Package: "example.org/acme/services/payments/events/outcome", Test: "TestEncodeRejectsInvalidOutcomes"},
		adoptiontest.RequiredTest{Package: "example.org/acme/services/inventory/events/subscriber", Test: "TestDecodeAcceptsValidOutcomes"},
		adoptiontest.RequiredTest{Package: "example.org/acme/services/inventory/events/subscriber", Test: "TestDecodeRejectsInvalidPayloadsAndEnvelopes"},
		adoptiontest.RequiredTest{Package: "example.org/acme/services/inventory/events/subscriber", Test: "TestConstructorsAndAuthorizerFailClosed"},
	)

	write(t, filepath.Join(paymentDir, "worker", "demo_gateway.go"), read(t, "testdata/payment_gateway.go.txt"))
	verifyAdoptedCommands(t, dir, binDir, []adoptedCommandSpec{
		{
			name:       "payments-api",
			pkg:        "./services/payments/cmd/api",
			reqMods:    []string{"github.com/riverqueue/river"},
			forbidMods: []string{"github.com/nats-io/", "github.com/pressly/goose/v3"},
			forbidPkgs: []string{
				"example.org/acme/services/payments/worker",
				"example.org/acme/services/inventory",
			},
		},
		{
			name:       "payments-local-worker",
			pkg:        "./services/payments/cmd/worker",
			reqMods:    []string{"github.com/riverqueue/river"},
			forbidMods: []string{"github.com/nats-io/", "github.com/pressly/goose/v3"},
			forbidPkgs: []string{"example.org/acme/services/payments/events", "example.org/acme/services/inventory"},
		},
		{
			name:       "payments-local-migrate",
			pkg:        "./services/payments/cmd/migrate",
			reqMods:    []string{"github.com/pressly/goose/v3", "github.com/riverqueue/river"},
			forbidMods: []string{"github.com/nats-io/"},
			forbidPkgs: []string{"example.org/acme/services/payments/events", "example.org/acme/services/inventory"},
		},
		{
			name:       "payments-worker",
			pkg:        "./services/payments/events/cmd/worker",
			reqMods:    []string{"github.com/riverqueue/river"},
			forbidMods: []string{"github.com/nats-io/", "github.com/pressly/goose/v3"},
			forbidPkgs: []string{"example.org/acme/services/inventory"},
		},
		{
			name:       "payments-relay",
			pkg:        "./services/payments/events/cmd/relay",
			reqMods:    []string{"github.com/riverqueue/river", "github.com/nats-io/nats.go"},
			forbidMods: []string{"github.com/pressly/goose/v3"},
			forbidPkgs: []string{
				"example.org/acme/services/inventory",
			},
		},
		{
			name:       "payments-migrate",
			pkg:        "./services/payments/events/cmd/migrate",
			reqMods:    []string{"github.com/pressly/goose/v3", "github.com/riverqueue/river"},
			forbidMods: []string{"github.com/nats-io/"},
			forbidPkgs: []string{
				"example.org/acme/services/inventory",
			},
		},
		{
			name:       "inventory-migrate",
			pkg:        "./services/inventory/events/cmd/migrate",
			reqMods:    []string{"github.com/pressly/goose/v3"},
			forbidMods: []string{"github.com/riverqueue/", "github.com/nats-io/"},
			forbidPkgs: []string{
				"example.org/acme/services/payments",
			},
		},
		{
			name:       "inventory-subscriber",
			pkg:        "./services/inventory/events/cmd/subscriber",
			reqMods:    []string{"github.com/nats-io/nats.go"},
			forbidMods: []string{"github.com/riverqueue/", "github.com/pressly/goose/v3"},
			forbidPkgs: []string{
				"example.org/acme/services/payments/worker",
				"example.org/acme/services/payments/enqueue",
			},
		},
	})

	assertMigrationPlan(t, filepath.Join(dir, "services", "inventory"), filepath.Join(binDir, "inventory-migrate"), []string{"app", "worker"}, false)
	assertMigrationPlan(t, filepath.Join(dir, "services", "payments"), filepath.Join(binDir, "payments-migrate"), []string{"app", "worker"}, true)

	for _, mode := range []string{"local", "events"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			cluster := pgtest.StartFrom(t, dir)
			migrate := func(owner, binary, applied string) {
				t.Helper()
				cluster.Prepare(t, owner, "app,worker")
				cfg := cluster.Config(owner + "_migrator")
				serviceDir := filepath.Join(dir, "services", owner)
				runAdoptedMigrate(t, filepath.Join(binDir, binary), serviceDir, cfg, applied)
				runAdoptedMigrate(t, filepath.Join(binDir, binary), serviceDir, cfg, "applied=0")
			}
			if mode == "local" {
				migrate("payments", "payments-local-migrate", "applied=4")
			} else {
				migrate("payments", "payments-migrate", "applied=4")
				migrate("inventory", "inventory-migrate", "applied=2")
			}
			verifyAdoptedSaga(t, cluster, t.TempDir(), binDir, mode)
		})
	}
}

func verifyAdoptedSaga(t *testing.T, cluster *pgtest.Cluster, dir, binDir, mode string) {
	t.Helper()
	ctx := t.Context()
	admin := func(owner string) *pgx.Conn {
		db, err := pgx.Connect(ctx, cluster.AdminDSN(owner))
		check(t, err)
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			_ = db.Close(cleanup)
		})
		return db
	}
	payments := admin("payments")
	diag := pgtest.DiagnosticReader(t, payments, "payments_saga.sql")
	tenant, buyer := uuid.NewV7(), uuid.NewV7()
	reservation, order := uuid.NewV7(), uuid.NewV7()
	var inventory *pgx.Conn
	if mode == "events" {
		inventory = admin("inventory")
		_, err := inventory.Exec(ctx, "INSERT INTO app.stock_item (tenant_id, sku, available) VALUES ($1, 'last', 0)", tenant)
		check(t, err)
		_, err = inventory.Exec(ctx, `INSERT INTO app.stock_reservation
			(tenant_id, reservation_id, order_id, principal_id, request_key, sku, quantity)
			VALUES ($1, $2, $3, $4, $5, 'last', 1)`, tenant, reservation, order, buyer, uuid.NewV7())
		check(t, err)
	}

	start := func(name, readyURL string, cfg map[string]any) *probe.Process {
		t.Helper()
		raw, err := json.Marshal(cfg)
		check(t, err)
		path := filepath.Join(t.TempDir(), name+".yaml")
		check(t, os.WriteFile(path, raw, 0o600))
		return startHostProc(t, hostProcConfig{dir: dir, env: []string{}, readyURL: readyURL}, filepath.Join(binDir, name), "-f", path)
	}
	addr := freeLoopbackAddr(t)
	url := "http://" + addr
	api := start("payments-api", url, map[string]any{
		"Profile": "local", "ListenOn": addr, "TimeoutMillis": 2000, "MaxBytes": 4096, "MaxConcurrent": 16,
		"TenantID": tenant.String(), "PrincipalID": buyer.String(), "Postgres": cluster.Config("payments_app"),
	})
	body, err := json.Marshal(map[string]any{
		"reservation_id": reservation.String(), "order_id": order.String(),
		"amount_minor": 1500, "currency": "USD", "payment_token": "tok_saga",
	})
	check(t, err)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url+"/v1/payments", bytes.NewReader(body))
	check(t, err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", `"`+uuid.NewV7().String()+`"`)
	resp := probe.Send(req, 4096)
	check(t, resp.Err)
	if resp.Status != http.StatusAccepted {
		t.Fatalf("POST /v1/payments = %d, want 202", resp.Status)
	}
	var accepted struct {
		ID string `json:"payment_id"`
	}
	check(t, json.Unmarshal(resp.Body, &accepted))
	stopHostProc(t, api, "payments-api")

	workerCfg := map[string]any{"Postgres": cluster.Config("payments_worker")}
	checkCalls := func(want string) {
		t.Helper()
		if got := string(read(t, filepath.Join(dir, "provider.log"))); got != want {
			t.Fatalf("provider calls = %q, want %q", got, want)
		}
	}
	charge := "charge " + accepted.ID + "\n"
	refuse := func(name string) {
		t.Helper()
		p := start(name, "", workerCfg)
		wait, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if err := p.WaitContext(wait); err == nil || wait.Err() != nil || !strings.Contains(p.Stderr(), "job_access_check_failed") {
			t.Fatalf("%s: expected mode refusal, got %v: %s", name, err, p.Output())
		}
		var untouched bool
		check(t, diag.QueryRow(ctx, `SELECT status='pending' AND dispatch_count=0 AND inquiry_count=0
			AND payment_job_state='available' AND payment_job_attempt=0
			FROM diagnostics.payments_saga WHERE payment_id=$1`, accepted.ID).Scan(&untouched))
		if !untouched {
			t.Fatalf("%s touched the pending payment", name)
		}
	}
	if mode == "local" {
		refuse("payments-worker")
		refuse("payments-relay")
		local := start("payments-local-worker", "", workerCfg)
		pgtest.AwaitSQL(t, diag, 20*time.Second, 50*time.Millisecond,
			`SELECT status='succeeded' AND payment_job_state='completed' AND dispatch_count=1
				AND fact_event_id=outcome_event_id AND fact_outcome='succeeded' AND outbox_job_id IS NULL
				FROM diagnostics.payments_saga WHERE payment_id=$1`, accepted.ID)
		stopHostProc(t, local, "payments-local-worker")
		checkCalls(charge)
		return
	}
	refuse("payments-local-worker")
	_, err = payments.Exec(ctx, `ALTER TABLE app.river_job ADD CONSTRAINT block_outbox CHECK (kind <> 'publish_event_v1');
		UPDATE app.river_job SET max_attempts=1 WHERE kind='payment_settle_v1'`)
	check(t, err)
	worker := start("payments-worker", "", workerCfg)
	pgtest.AwaitSQL(t, diag, 20*time.Second, 50*time.Millisecond, `SELECT status='uncertain'
		AND dispatch_count=1 AND inquiry_count=0 AND payment_job_state='discarded'
		AND outcome_event_id IS NULL AND fact_event_id IS NULL AND outbox_job_id IS NULL
		FROM diagnostics.payments_saga WHERE payment_id=$1`, accepted.ID)
	stopHostProc(t, worker, "payments-worker")
	checkCalls(charge)
	_, err = payments.Exec(ctx, `ALTER TABLE app.river_job DROP CONSTRAINT block_outbox`)
	check(t, err)
	var restart time.Time
	check(t, payments.QueryRow(ctx, `UPDATE app.payments SET pay_by=now()-interval '1 minute'
		WHERE payment_id=$1 RETURNING clock_timestamp()`, accepted.ID).Scan(&restart))
	worker = start("payments-worker", "", workerCfg)
	pgtest.AwaitSQL(t, payments, 20*time.Second, 50*time.Millisecond, `SELECT EXISTS (
		SELECT FROM app.river_job WHERE kind='payment_reconcile_v1' AND state='completed' AND finalized_at >= $1)`, restart)
	pgtest.AwaitSQL(t, diag, 20*time.Second, 50*time.Millisecond, `SELECT status='succeeded'
		AND dispatch_count=1 AND inquiry_count=1 AND fact_evidence_source='provider_inquiry'
		FROM diagnostics.payments_saga WHERE payment_id=$1`, accepted.ID)
	var eventID string
	var publish bool
	check(t, diag.QueryRow(ctx, `SELECT outcome_event_id::text, fact_outcome='succeeded'
		AND fact_event_id=outcome_event_id AND outbox_job_id IS NOT NULL AND count(*) OVER ()=1
		FROM diagnostics.payments_saga WHERE payment_id=$1`, accepted.ID).Scan(&eventID, &publish))
	if !publish {
		t.Fatal("payment succeeded without its matching fact and publication job")
	}
	stopHostProc(t, worker, "payments-worker")

	brk := broker.StartPayments(t)
	relay := start("payments-relay", "", map[string]any{
		"Postgres": cluster.Config("payments_worker"), "JetStream": brk.Config(broker.Publisher),
	})
	pgtest.AwaitSQL(t, diag, 20*time.Second, 50*time.Millisecond, `SELECT outbox_job_state='completed'
		AND outbox_stream='PAYMENTS' AND outbox_sequence='1' FROM diagnostics.payments_saga WHERE payment_id=$1`, accepted.ID)
	stopHostProc(t, relay, "payments-relay")

	const stream, durable = "PAYMENTS", "INVENTORY_PAYMENT_OUTCOME"
	provisioner, err := jetstream.Open(ctx, brk.Config(broker.Provisioner))
	check(t, err)
	defer provisioner.Conn.Close()
	consumer, err := provisioner.JS.Consumer(ctx, stream, durable)
	check(t, err)
	for pass := range 2 {
		if pass == 1 {
			info, err := consumer.Info(ctx)
			check(t, err)
			check(t, provisioner.JS.DeleteConsumer(ctx, stream, durable))
			consumer, err = provisioner.JS.CreateConsumer(ctx, stream, info.Config)
			check(t, err)
		}
		sub := start("inventory-subscriber", "", map[string]any{
			"Postgres": cluster.Config("inventory_worker"), "JetStream": brk.Config(broker.Subscriber),
			"LogicalConsumer": "inventory.payment_outcome", "Durable": durable, "Generation": "g1",
		})
		_, err = backoff.Retry(ctx, func() (bool, error) {
			info, err := consumer.Info(ctx)
			if err != nil {
				return false, backoff.Permanent(err)
			}
			if info.AckFloor.Stream != 1 || info.NumAckPending != 0 || info.NumPending != 0 {
				return false, errors.New("waiting for Inventory to acknowledge the payment outcome")
			}
			return true, nil
		}, backoff.WithBackOff(backoff.NewConstantBackOff(50*time.Millisecond)), backoff.WithMaxElapsedTime(15*time.Second))
		check(t, err)
		stopHostProc(t, sub, "inventory-subscriber")
		var confirmed bool
		check(t, inventory.QueryRow(ctx, `SELECT count(*)=1 AND bool_and(d.outcome='confirmed'
			AND d.reason='payment_settled' AND d.request_key=$3 AND d.evidence_ref=$4)
			AND (SELECT count(*)=1 AND bool_and(event_id=$3 AND stream_sequence=1) FROM app.inbox)
			AND NOT EXISTS (SELECT FROM app.inbox_quarantine)
			AND (SELECT available=0 FROM app.stock_item WHERE tenant_id=$1 AND sku='last')
			FROM app.stock_reservation_decision d WHERE tenant_id=$1 AND reservation_id=$2`,
			tenant, reservation, eventID, "payment:"+accepted.ID+":"+eventID).Scan(&confirmed))
		if !confirmed {
			t.Fatalf("delivery %d: expected one confirmed reservation and one matching Inbox receipt", pass+1)
		}
	}
	checkCalls(charge + "status " + accepted.ID + "\n")
}
