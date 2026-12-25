//go:build integration

package integration_test

import (
	"encoding/json/v2"
	"errors"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	"example.com/backend/examples/payments"
	payenqueue "example.com/backend/examples/payments/enqueue"
	paymentsevents "example.com/backend/examples/payments/events"
	"example.com/backend/examples/payments/httpprovider"
	"example.com/backend/examples/payments/internal/svc"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/idempotency"
	jobenqueue "example.com/backend/internal/platform/jobs/enqueue"
	jobsmigrate "example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func TestPaymentSchemaUpgradeAndVariantABoundary(t *testing.T) {
	verifySQL, err := os.ReadFile("../verify.sql")
	check(t, err)
	mig001, err := os.ReadFile("../migrations/00001_river.sql")
	check(t, err)

	stage1 := t.TempDir()
	check(t, os.MkdirAll(filepath.Join(stage1, "migrations"), 0o750))
	check(t, os.WriteFile(filepath.Join(stage1, "migrations", "00001_river.sql"), mig001, 0o600))

	t.Run("compatibleUpgradePreservesDeclinedHistoryAndRejectsOldPartialIndex", func(t *testing.T) {
		ctx := t.Context()
		c := pgtest.Start(t)
		c.Prepare(t, "payments", "app,worker")
		if _, err := migrate.Run(ctx, migrate.Options{
			Owner:      "payments",
			Roles:      []string{"app", "worker"},
			River:      jobsmigrate.River{},
			Migrations: os.DirFS(filepath.Join(stage1, "migrations")),
			VerifySQL:  "SELECT true;\n",
			Config:     c.Config("payments_migrator"),
		}); err != nil {
			t.Fatalf("stage1 migrate failed: %v", err)
		}
		admin := connectAdmin(t, ctx, c.AdminDSN("payments"))

		var ok bool
		check(t, admin.QueryRow(ctx, string(verifySQL)).Scan(&ok))
		if ok {
			t.Fatal("verify.sql accepted 00001-only schema with partial index")
		}
		workerPool := openWorkerPool(t, "payments", c.Config("payments_worker"))
		if payworker.CheckAccess(ctx, workerPool) == nil {
			t.Error("worker accepted a schema without payments.order_id")
		}
		if payworker.CheckFactAccess(ctx, workerPool) == nil {
			t.Error("worker accepted a schema without fact correlation columns")
		}

		_, err = admin.Exec(ctx, `CREATE UNIQUE INDEX payments_reservation_unique_idx ON app.payments (tenant_id, reservation_id) WHERE status <> 'declined'`)
		check(t, err)
		check(t, admin.QueryRow(ctx, string(verifySQL)).Scan(&ok))
		if ok {
			t.Fatal("verify.sql accepted partial index bearing target name")
		}
		_, err = admin.Exec(ctx, `DROP INDEX app.payments_reservation_unique_idx`)
		check(t, err)

		tenantID := uuid.New().String()
		principalID := uuid.New().String()
		resID := uuid.New().String()
		payID := uuid.New().String()
		evID := uuid.New().String()
		_, err = admin.Exec(ctx, `INSERT INTO app.payments
			(payment_id, tenant_id, principal_id, reservation_id, amount_minor, currency, pay_by, status, decline_code, evidence_source, outcome_event_id, finalized_at)
			VALUES ($1, $2, $3, $4, 1500, 'USD', now() + interval '1 hour', 'declined', 'insufficient_funds', 'provider_direct', $5, now())`,
			payID, tenantID, principalID, resID, evID)
		check(t, err)
		_, err = admin.Exec(ctx, `INSERT INTO app.payment_facts
			(event_id, payment_id, reservation_id, outcome, decline_code, evidence_source)
			VALUES ($1, $2, $3, 'declined', 'insufficient_funds', 'provider_direct')`,
			evID, payID, resID)
		check(t, err)
		legacyKey := uuid.New().String()
		_, err = admin.Exec(ctx, `INSERT INTO app.request_receipt
			(tenant_id, principal_id, operation, idempotency_key, comparison_version, intent, response_version, http_status, response)
			VALUES ($1, $2, 'payment.start', $3, 1,
				jsonb_build_object('reservation_id', $4::uuid, 'amount_minor', 1500, 'currency', 'USD'), 1, 202,
				jsonb_build_object('payment_id', $5::uuid, 'reservation_id', $4::uuid, 'status', 'pending'))`,
			tenantID, principalID, legacyKey, resID, payID)
		check(t, err)

		if out, err := c.Migration(t, "..", "payments").CombinedOutput(); err != nil {
			t.Fatalf("compatible upgrade failed: %v\n%s", err, out)
		}
		check(t, admin.QueryRow(ctx, string(verifySQL)).Scan(&ok))
		if !ok {
			t.Fatal("verify.sql returned false after compatible upgrade")
		}

		for _, badIndex := range []struct {
			name string
			ddl  string
		}{
			{
				name: "partial_predicate_rejected",
				ddl:  `CREATE UNIQUE INDEX payments_reservation_unique_idx ON app.payments (tenant_id, reservation_id) WHERE status <> 'declined'`,
			},
			{
				name: "wrong_keys_rejected",
				ddl:  `CREATE UNIQUE INDEX payments_reservation_unique_idx ON app.payments (reservation_id)`,
			},
			{
				name: "non_unique_rejected",
				ddl:  `CREATE INDEX payments_reservation_unique_idx ON app.payments (tenant_id, reservation_id)`,
			},
		} {
			_, err = admin.Exec(ctx, `DROP INDEX app.payments_reservation_unique_idx`)
			check(t, err)
			_, err = admin.Exec(ctx, badIndex.ddl)
			check(t, err)
			check(t, admin.QueryRow(ctx, string(verifySQL)).Scan(&ok))
			if ok {
				t.Fatalf("verify.sql accepted invalid index variant %s", badIndex.name)
			}
		}
		_, err = admin.Exec(ctx, `DROP INDEX app.payments_reservation_unique_idx`)
		check(t, err)
		_, err = admin.Exec(ctx, `CREATE UNIQUE INDEX payments_reservation_unique_idx ON app.payments (tenant_id, reservation_id)`)
		check(t, err)
		check(t, admin.QueryRow(ctx, string(verifySQL)).Scan(&ok))
		if !ok {
			t.Fatal("verify.sql failed after restoring valid unconditional unique index")
		}

		check(t, payworker.CheckAccess(ctx, workerPool))
		check(t, payworker.CheckFactAccess(ctx, workerPool))
		var preservedStatus string
		var preservedFactOutcome string
		var legacyFactTenant *string
		check(t, admin.QueryRow(ctx, `SELECT status FROM app.payments WHERE payment_id=$1`, payID).Scan(&preservedStatus))
		check(t, admin.QueryRow(ctx, `SELECT outcome, tenant_id::text FROM app.payment_facts WHERE event_id=$1`, evID).Scan(&preservedFactOutcome, &legacyFactTenant))
		if preservedStatus != "declined" || preservedFactOutcome != "declined" || legacyFactTenant != nil {
			t.Fatalf("upgrade altered historical data: status=%q fact=%q tenant=%v", preservedStatus, preservedFactOutcome, legacyFactTenant)
		}

		appPool := openPool(t, "payments", c.Config("payments_app"))
		upgradedSvc, err := svc.New(appPool)
		check(t, err)
		legacy, outcome, err := upgradedSvc.StartPayment(ctx, svc.Actor{TenantID: tenantID, PrincipalID: principalID}, legacyKey, svc.StartRequest{
			ReservationID: resID, AmountMinor: 1500, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		if outcome != idempotency.OutcomeReplayed || legacy.PaymentID != payID || legacy.OrderID != "" || legacy.Status != "pending" {
			t.Fatalf("legacy payment receipt changed: %+v (%s)", legacy, outcome)
		}
		if _, _, err := upgradedSvc.StartPayment(ctx, svc.Actor{TenantID: tenantID, PrincipalID: principalID}, uuid.New().String(), svc.StartRequest{
			ReservationID: resID, OrderID: uuid.New().String(), AmountMinor: 1500, Currency: "USD", PaymentToken: "tok_synth_ok",
		}); !errors.Is(err, svc.ErrConflict) {
			t.Fatalf("second payment on legacy declined reservation after upgrade got %v, want svc.ErrConflict", err)
		}

		_, err = migrate.Run(ctx, migrate.Options{
			Owner:           "payments",
			Roles:           []string{"app", "worker"},
			River:           jobsmigrate.River{},
			Migrations:      payments.MigrationsFS,
			VerifySQL:       payments.VerifySQL,
			ExtraMigrations: []fs.FS{paymentsevents.MigrationsFS},
			ExtraVerifySQL:  []string{paymentsevents.VerifySQL},
			Config:          c.Config("payments_migrator"),
		})
		check(t, err)
		ins, err := jobenqueue.NewInserter()
		check(t, err)
		legacyNoOrderID, missingTokenID := uuid.New().String(), uuid.New().String()
		check(t, pgx.BeginFunc(ctx, admin, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `INSERT INTO app.payments
				(payment_id, tenant_id, principal_id, reservation_id, order_id, amount_minor, currency, payment_token, pay_by)
				VALUES ($1, $2, $3, $4, NULL, 1200, 'USD', 'tok_legacy', now() + interval '5 minutes'),
				       ($5, $2, $3, $6, $7, 1300, 'USD', NULL, now() + interval '5 minutes')`,
				legacyNoOrderID, tenantID, principalID, uuid.New().String(), missingTokenID, uuid.New().String(), uuid.New().String()); err != nil {
				return err
			}
			for _, pid := range []string{legacyNoOrderID, missingTokenID} {
				if _, err := ins.InsertTx(ctx, tx, payenqueue.Args{PaymentID: pid}, &river.InsertOpts{Queue: payenqueue.Queue}); err != nil {
					return err
				}
			}
			return nil
		}))

		var providerHits atomic.Int32
		denyURL, caPath, keyPath := startTLSProviderStub(t, "events-worker-test-key", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			providerHits.Add(1)
			w.WriteHeader(http.StatusInternalServerError)
		}))
		wDir := t.TempDir()
		evWorkerBin := filepath.Join(wDir, "payments-events-worker")
		if out, buildErr := exec.CommandContext(ctx, "go", "build", "-o", evWorkerBin, "../events/cmd/worker").CombinedOutput(); buildErr != nil {
			t.Fatalf("build events worker: %v\n%s", buildErr, out)
		}
		evCfgPath := filepath.Join(wDir, "worker.yaml")
		evCfgRaw, err := json.Marshal(map[string]any{
			"Postgres": c.Config("payments_worker"),
			"Provider": httpprovider.Config{
				ProviderName: "simpay", BaseURL: denyURL, AccountID: "acct-legacy",
				APIKeyFile: keyPath, CAFile: caPath, RequestTimeoutMillis: 1000, MaxWorkers: 2,
			},
			"DispatchSettleWaitMillis": 10,
		})
		check(t, err)
		check(t, os.WriteFile(evCfgPath, evCfgRaw, 0o600))

		evProc := probe.StartProcess(t, probe.ProcessConfig{WaitDelay: 10 * time.Second}, evWorkerBin, "-f", evCfgPath)
		awaitSQLOrDone(t, ctx, admin, evProc.Done(), evProc.Wait, 20*time.Second, 25*time.Millisecond, `SELECT
			EXISTS (SELECT FROM app.river_job WHERE queue='payments' AND args->>'payment_id'=$1 AND state='cancelled' AND attempt=1)
			AND EXISTS (SELECT FROM app.payments WHERE payment_id=$2 AND status='declined' AND decline_code='payment_token_missing' AND evidence_source='pre_send_rejected')`,
			legacyNoOrderID, missingTokenID)
		if evErr := evProc.Stop(); evErr != nil {
			t.Fatalf("events worker did not drain cleanly: %v\n%s", evErr, evProc.Output())
		}

		if providerHits.Load() != 0 || !strings.Contains(evProc.Output(), "payment_reconciliation_required") {
			t.Fatalf("events worker legacy check failed: providerHits=%d logs:\n%s", providerHits.Load(), evProc.Output())
		}
		var legacySafe bool
		check(t, admin.QueryRow(ctx, `SELECT
			(SELECT status='pending' FROM app.payments WHERE payment_id=$1)
			AND NOT EXISTS (SELECT FROM app.payment_facts WHERE payment_id=$1)
			AND (SELECT count(*)=1 FROM app.payment_facts WHERE payment_id=$2)
			AND (SELECT count(*)=1 FROM app.outbox_publication op JOIN app.payments p ON p.outcome_event_id=op.event_id WHERE p.payment_id=$2)`,
			legacyNoOrderID, missingTokenID).Scan(&legacySafe))
		if !legacySafe {
			t.Fatal("legacy missing-order or missing-token payment left unexpected DB state")
		}
	})

	t.Run("incompatibleLegacyDuplicatesFailClosedWithoutDataLoss", func(t *testing.T) {
		ctx := t.Context()
		c := pgtest.Start(t)
		c.Prepare(t, "payments", "app,worker")
		if _, err := migrate.Run(ctx, migrate.Options{
			Owner:      "payments",
			Roles:      []string{"app", "worker"},
			River:      jobsmigrate.River{},
			Migrations: os.DirFS(filepath.Join(stage1, "migrations")),
			VerifySQL:  "SELECT true;\n",
			Config:     c.Config("payments_migrator"),
		}); err != nil {
			t.Fatalf("stage1 migrate failed: %v", err)
		}
		admin := connectAdmin(t, ctx, c.AdminDSN("payments"))

		tenantID := uuid.New().String()
		principalID := uuid.New().String()
		resID := uuid.New().String()
		pay1, pay2 := uuid.New().String(), uuid.New().String()
		ev1, ev2 := uuid.New().String(), uuid.New().String()
		_, err = admin.Exec(ctx, `INSERT INTO app.payments
			(payment_id, tenant_id, principal_id, reservation_id, amount_minor, currency, pay_by, status, decline_code, evidence_source, outcome_event_id, finalized_at)
			VALUES ($1, $2, $3, $4, 1500, 'USD', now() + interval '1 hour', 'declined', 'insufficient_funds', 'provider_direct', $5, now())`,
			pay1, tenantID, principalID, resID, ev1)
		check(t, err)
		_, err = admin.Exec(ctx, `INSERT INTO app.payments
			(payment_id, tenant_id, principal_id, reservation_id, amount_minor, currency, pay_by, status, provider_name, provider_charge_id, evidence_source, outcome_event_id, finalized_at)
			VALUES ($1, $2, $3, $4, 1500, 'USD', now() + interval '1 hour', 'succeeded', 'simpay', 'chg_legacy_2', 'provider_direct', $5, now())`,
			pay2, tenantID, principalID, resID, ev2)
		check(t, err)
		_, err = admin.Exec(ctx, `INSERT INTO app.payment_facts
			(event_id, payment_id, reservation_id, outcome, decline_code, evidence_source)
			VALUES ($1, $2, $3, 'declined', 'insufficient_funds', 'provider_direct')`,
			ev1, pay1, resID)
		check(t, err)
		_, err = admin.Exec(ctx, `INSERT INTO app.payment_facts
			(event_id, payment_id, reservation_id, outcome, provider_name, provider_charge_id, evidence_source)
			VALUES ($1, $2, $3, 'succeeded', 'simpay', 'chg_legacy_2', 'provider_direct')`,
			ev2, pay2, resID)
		check(t, err)

		if out, err := c.Migration(t, "..", "payments").CombinedOutput(); err == nil {
			t.Fatalf("upgrade unexpectedly succeeded with legacy duplicate payments:\n%s", out)
		}

		var paymentRows, factRows int
		check(t, admin.QueryRow(ctx, `SELECT
			(SELECT count(*) FROM app.payments WHERE tenant_id=$1 AND reservation_id=$2),
			(SELECT count(*) FROM app.payment_facts WHERE reservation_id=$2)`,
			tenantID, resID).Scan(&paymentRows, &factRows))
		if paymentRows != 2 || factRows != 2 {
			t.Fatalf("failed upgrade deleted or modified historical records: payments=%d facts=%d", paymentRows, factRows)
		}
		var ok bool
		check(t, admin.QueryRow(ctx, string(verifySQL)).Scan(&ok))
		if ok {
			t.Fatal("verify.sql passed despite invalid unique index after failed upgrade")
		}
	})
}
