//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"
	"github.com/riverqueue/river"

	"example.com/backend/examples/inventory"
	inventoryevents "example.com/backend/examples/inventory/events"
	"example.com/backend/examples/inventory/events/subscriber"
	"example.com/backend/examples/inventory/internal/stock"
	"example.com/backend/examples/payments"
	payenqueue "example.com/backend/examples/payments/enqueue"
	paymentsevents "example.com/backend/examples/payments/events"
	"example.com/backend/examples/payments/events/outcome"
	"example.com/backend/examples/payments/httpprovider"
	"example.com/backend/examples/payments/provider"
	payrecover "example.com/backend/examples/payments/recover"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/inbox/reconcile"
	"example.com/backend/internal/platform/inbox/redrive"
	"example.com/backend/internal/platform/inbox/runner"
	"example.com/backend/internal/platform/jetstream"
	jobenqueue "example.com/backend/internal/platform/jobs/enqueue"
	jobsmigrate "example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/paymenttest"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func startSagaProc(t *testing.T, bin string, args ...string) *probe.Process {
	t.Helper()
	return probe.StartProcess(t, probe.ProcessConfig{WaitDelay: 10 * time.Second}, bin, args...)
}

func stopSagaProc(t *testing.T, p *probe.Process) {
	t.Helper()
	if err := p.Stop(); err != nil {
		t.Fatalf("process exit error: %v\n%s", err, p.Output())
	}
}

type sagaEnv struct {
	cluster *pgtest.Cluster
	sim     *paymenttest.Server
	brk     *broker.Server

	invAdmin *pgx.Conn
	payAdmin *pgx.Conn
	payRO    *pgx.Conn
	invRO    *pgx.Conn

	invAppPool    *pgxpool.Pool
	invWorkerPool *pgxpool.Pool
	payAppPool    *pgxpool.Pool
	payWorkerPool *pgxpool.Pool

	invStore    stock.Store
	payInserter *river.Client[pgx.Tx]

	payWorkerBin    string
	payRelayBin     string
	payRecoverBin   string
	invSubBin       string
	invRedriveBin   string
	invReconcileBin string

	tenant        uuid.UUID
	buyer         stock.Actor
	sagaPrincipal uuid.UUID
}

func newSagaEnv(t *testing.T) *sagaEnv {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()

	cluster := pgtest.Start(t)
	cluster.Prepare(t, "inventory", "app,worker")
	cluster.Prepare(t, "payments", "app,worker")
	cluster.Prepare(t, "provider", "app")

	if _, err := migrate.Run(ctx, migrate.Options{
		Owner:           "inventory",
		Roles:           []string{"app", "worker"},
		Migrations:      inventory.MigrationsFS,
		VerifySQL:       inventory.VerifySQL,
		ExtraMigrations: []fs.FS{inventoryevents.MigrationsFS},
		ExtraVerifySQL:  []string{inventoryevents.VerifySQL},
		Config:          cluster.Config("inventory_migrator"),
	}); err != nil {
		t.Fatalf("migrate inventory events: %v", err)
	}
	if _, err := migrate.Run(ctx, migrate.Options{
		Owner:           "payments",
		Roles:           []string{"app", "worker"},
		River:           jobsmigrate.River{},
		Migrations:      payments.MigrationsFS,
		VerifySQL:       payments.VerifySQL,
		ExtraMigrations: []fs.FS{paymentsevents.MigrationsFS},
		ExtraVerifySQL:  []string{paymentsevents.VerifySQL},
		Config:          cluster.Config("payments_migrator"),
	}); err != nil {
		t.Fatalf("migrate payments events: %v", err)
	}

	invAdmin, err := pgx.Connect(ctx, cluster.AdminDSN("inventory"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanCtx, stop := cleanupContext(t)
		defer stop()
		_ = invAdmin.Close(cleanCtx)
	})
	payAdmin, err := pgx.Connect(ctx, cluster.AdminDSN("payments"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanCtx, stop := cleanupContext(t)
		defer stop()
		_ = payAdmin.Close(cleanCtx)
	})
	provAdmin, err := pgx.Connect(ctx, cluster.AdminDSN("provider"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanCtx, stop := cleanupContext(t)
		defer stop()
		_ = provAdmin.Close(cleanCtx)
	})
	if err := paymenttest.Provision(ctx, provAdmin); err != nil {
		t.Fatal(err)
	}

	crossPayToInv := cluster.Config("payments_worker")
	crossPayToInv.Database = "inventory"
	if p, err := postgres.NewWorkerPool(ctx, "inventory", crossPayToInv); err == nil {
		p.Close()
		t.Fatal("payments_worker connected to inventory database")
	}
	crossInvToPay := cluster.Config("inventory_worker")
	crossInvToPay.Database = "payments"
	if p, err := postgres.NewWorkerPool(ctx, "payments", crossInvToPay); err == nil {
		p.Close()
		t.Fatal("inventory_worker connected to payments database")
	}

	invAppPool, err := postgres.NewPool(ctx, "inventory", cluster.Config("inventory_app"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(invAppPool.Close)
	invWorkerPool, err := postgres.NewWorkerPool(ctx, "inventory", cluster.Config("inventory_worker"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(invWorkerPool.Close)
	payAppPool, err := postgres.NewPool(ctx, "payments", cluster.Config("payments_app"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(payAppPool.Close)
	payWorkerPool, err := postgres.NewWorkerPool(ctx, "payments", cluster.Config("payments_worker"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(payWorkerPool.Close)
	provPool, err := postgres.NewPool(ctx, "provider", cluster.Config("provider_app"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(provPool.Close)

	invStore := stock.Store{DB: invAppPool, Authorize: allowAuthorizer}
	if err := invStore.CheckStartup(ctx); err != nil {
		t.Fatalf("inventory CheckStartup: %v", err)
	}
	if err := subscriber.CheckAccess(ctx, invWorkerPool); err != nil {
		t.Fatalf("inventory subscriber CheckAccess: %v", err)
	}
	if err := subscriber.CheckAccess(ctx, invAppPool); !errors.Is(err, subscriber.ErrAccess) {
		t.Fatalf("inventory subscriber CheckAccess(app) = %v, want ErrAccess", err)
	}
	if err := subscriber.CheckAccess(ctx, nil); !errors.Is(err, subscriber.ErrAccess) {
		t.Fatalf("inventory subscriber CheckAccess(nil) = %v, want ErrAccess", err)
	}
	if err := payworker.CheckAccess(ctx, payWorkerPool); err != nil {
		t.Fatalf("payments worker CheckAccess: %v", err)
	}
	if err := outcome.CheckAccess(ctx, payWorkerPool); err != nil {
		t.Fatalf("payments outcome CheckAccess: %v", err)
	}
	if err := outcome.CheckAccess(ctx, payAppPool); err == nil {
		t.Fatal("payments outcome CheckAccess(app) unexpectedly succeeded")
	}
	if err := outcome.CheckAccess(ctx, nil); err == nil {
		t.Fatal("payments outcome CheckAccess(nil) unexpectedly succeeded")
	}
	if _, err := invAppPool.Exec(ctx, "SELECT 1 FROM app.inbox LIMIT 0"); err == nil {
		t.Fatal("inventory_app unexpectedly read app.inbox")
	}
	if _, err := payAppPool.Exec(ctx, "SELECT 1 FROM app.outbox_publication LIMIT 0"); err == nil {
		t.Fatal("payments_app unexpectedly read app.outbox_publication")
	}

	payInserter, err := jobenqueue.NewInserter()
	if err != nil {
		t.Fatal(err)
	}

	sim := paymenttest.Start(t, provPool)
	brk := broker.StartPayments(t)

	binDir := t.TempDir()
	bins := []struct {
		out string
		pkg string
	}{
		{filepath.Join(binDir, "payments-worker"), "../../payments/events/cmd/worker"},
		{filepath.Join(binDir, "payments-relay"), "../../payments/events/cmd/relay"},
		{filepath.Join(binDir, "payment-recover"), "../../payments/events/cmd/payment-recover"},
		{filepath.Join(binDir, "inventory-subscriber"), "../events/cmd/subscriber"},
		{filepath.Join(binDir, "inventory-inbox-redrive"), "../events/cmd/inbox-redrive"},
		{filepath.Join(binDir, "inventory-inbox-reconcile"), "../events/cmd/inbox-reconcile"},
	}
	for _, b := range bins {
		cmd := exec.CommandContext(ctx, "go", "build", "-o", b.out, b.pkg)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("build %s: %v\n%s", b.pkg, err, out)
		}
	}

	payRO := pgtest.DiagnosticReader(t, payAdmin, "payments_saga.sql", "outbox_payments.sql")
	invRO := pgtest.DiagnosticReader(t, invAdmin, "inventory_saga.sql", "inbox_diagnostics.sql")
	tenant := uuid.NewV7()

	return &sagaEnv{
		cluster:         cluster,
		sim:             sim,
		brk:             brk,
		invAdmin:        invAdmin,
		payAdmin:        payAdmin,
		payRO:           payRO,
		invRO:           invRO,
		invAppPool:      invAppPool,
		invWorkerPool:   invWorkerPool,
		payAppPool:      payAppPool,
		payWorkerPool:   payWorkerPool,
		invStore:        invStore,
		payInserter:     payInserter,
		payWorkerBin:    bins[0].out,
		payRelayBin:     bins[1].out,
		payRecoverBin:   bins[2].out,
		invSubBin:       bins[3].out,
		invRedriveBin:   bins[4].out,
		invReconcileBin: bins[5].out,
		tenant:          tenant,
		buyer:           stock.Actor{TenantID: tenant, PrincipalID: uuid.NewV7()},
		sagaPrincipal:   subscriber.ServicePrincipal(subscriber.LogicalConsumer),
	}
}

func (e *sagaEnv) startPaymentTx(ctx context.Context, spec payenqueue.Spec) (string, error) {
	tx, err := e.payAppPool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return "", err
	}
	defer func() { _ = postgres.Rollback(ctx, tx) }()
	id, err := payenqueue.StartTx(ctx, tx, e.payInserter, spec)
	if err != nil {
		return "", err
	}
	if err := postgres.Commit(ctx, tx); err != nil {
		return "", err
	}
	return id, nil
}

func writeJSONConfig(t *testing.T, name string, v any) string {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func (e *sagaEnv) paymentsWorkerConfig(t *testing.T, provCfg httpprovider.Config) string {
	t.Helper()
	return writeJSONConfig(t, "payments-worker.yaml", map[string]any{
		"Postgres":                 e.cluster.Config("payments_worker"),
		"Provider":                 provCfg,
		"DispatchSettleWaitMillis": 10,
	})
}

func (e *sagaEnv) paymentsRelayConfig(t *testing.T) string {
	t.Helper()
	return writeJSONConfig(t, "payments-relay.yaml", map[string]any{
		"Postgres":  e.cluster.Config("payments_worker"),
		"JetStream": e.brk.Config(broker.Publisher),
	})
}

func (e *sagaEnv) inventorySubscriberConfig(t *testing.T) string {
	t.Helper()
	return writeJSONConfig(t, "inventory-subscriber.yaml", map[string]any{
		"Postgres":        e.cluster.Config("inventory_worker"),
		"JetStream":       e.brk.Config(broker.Subscriber),
		"LogicalConsumer": subscriber.LogicalConsumer,
		"Durable":         subscriber.DefaultDurable,
		"Generation":      "g1",
	})
}

func (e *sagaEnv) reconcileConfig(t *testing.T, consumer, generation string) string {
	t.Helper()
	return writeJSONConfig(t, "reconcile.json", map[string]any{
		"Postgres":        e.cluster.Config("inventory_worker"),
		"JetStream":       e.brk.Config(broker.Recovery),
		"LogicalConsumer": consumer,
		"Durable":         subscriber.DefaultDurable,
		"Generation":      generation,
	})
}

func (e *sagaEnv) runPaymentRecover(t *testing.T, ctx context.Context, approval payrecover.Approval) payrecover.Report {
	t.Helper()
	appPath := writeJSONConfig(t, "approval.json", approval)
	cfgPath := writeJSONConfig(t, "recover.json", map[string]any{
		"Postgres":                 e.cluster.Config("payments_worker"),
		"Operator":                 approval.Actor,
		"ApprovalFile":             appPath,
		"Provider":                 e.sim.Config(),
		"OperatorProvider":         e.sim.OperatorConfig(),
		"DispatchSettleWaitMillis": 10,
	})
	cmd := exec.CommandContext(ctx, e.payRecoverBin, "-f", cfgPath)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("payment-recover (%s) failed: %v\n%s", approval.Action, err, out)
	}
	var rep payrecover.Report
	if err := json.Unmarshal(out, &rep); err != nil {
		t.Fatalf("parse payment-recover report: %v\n%s", err, out)
	}
	return rep
}

func (e *sagaEnv) seedStock(t *testing.T, ctx context.Context, tenant uuid.UUID, sku string, qty int64) {
	t.Helper()
	if _, err := e.invAdmin.Exec(ctx, "INSERT INTO app.stock_item (tenant_id, sku, available) VALUES ($1, $2, $3)", tenant, sku, qty); err != nil {
		t.Fatal(err)
	}
}

func (e *sagaEnv) reserveSKU(t *testing.T, ctx context.Context, buyer stock.Actor, sku string) stock.Reservation {
	t.Helper()
	e.seedStock(t, ctx, buyer.TenantID, sku, 1)
	res, _, err := e.invStore.Reserve(ctx, buyer, stock.ReserveRequest{
		OrderID: uuid.NewV7(), SKU: sku, Quantity: 1, Key: uuid.NewV7(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func (e *sagaEnv) startPayment(t *testing.T, ctx context.Context, buyer stock.Actor, res stock.Reservation, paymentID string, amount int64, token string, payBy time.Time) {
	t.Helper()
	if _, err := e.startPaymentTx(ctx, payenqueue.Spec{
		PaymentID:     paymentID,
		TenantID:      buyer.TenantID.String(),
		PrincipalID:   buyer.PrincipalID.String(),
		ReservationID: res.ID.String(),
		OrderID:       res.OrderID.String(),
		AmountMinor:   amount,
		Currency:      "USD",
		PaymentToken:  token,
		PayBy:         payBy,
	}); err != nil {
		t.Fatal(err)
	}
}

func (*sagaEnv) waitCond(t *testing.T, conn *pgx.Conn, query string, args ...any) {
	t.Helper()
	pgtest.AwaitSQL(t, conn, 20*time.Second, 25*time.Millisecond, query, args...)
}

func assertSignal(t *testing.T, conn *pgx.Conn, query string, args ...any) {
	t.Helper()
	var ok bool
	if err := conn.QueryRow(t.Context(), query, args...).Scan(&ok); err != nil || !ok {
		t.Fatalf("diagnostic expectation failed for %v: %s (%v)", args, query, err)
	}
}

func (e *sagaEnv) assertStock(t *testing.T, ctx context.Context, tenant uuid.UUID, sku string, initial, wantAvail int64) {
	t.Helper()
	var avail, openQty, confirmedQty int64
	if err := e.invAdmin.QueryRow(ctx, "SELECT available FROM app.stock_item WHERE tenant_id = $1 AND sku = $2", tenant, sku).Scan(&avail); err != nil {
		t.Fatal(err)
	}
	if err := e.invAdmin.QueryRow(ctx, `SELECT
		COALESCE(SUM(CASE WHEN d.outcome IS NULL THEN r.quantity ELSE 0 END), 0),
		COALESCE(SUM(CASE WHEN d.outcome = 'confirmed' THEN r.quantity ELSE 0 END), 0)
		FROM app.stock_reservation r
		LEFT JOIN app.stock_reservation_decision d
		  ON d.tenant_id = r.tenant_id AND d.reservation_id = r.reservation_id
		WHERE r.tenant_id = $1 AND r.sku = $2`, tenant, sku).Scan(&openQty, &confirmedQty); err != nil {
		t.Fatal(err)
	}
	if avail != wantAvail || avail+openQty+confirmedQty != initial {
		t.Fatalf("stock %s mismatch: available=%d (want %d), open=%d, confirmed=%d, initial=%d",
			sku, avail, wantAvail, openQty, confirmedQty, initial)
	}
}

func (e *sagaEnv) assertDecision(t *testing.T, ctx context.Context, tenant, resID uuid.UUID, wantOutcome stock.Outcome, wantReason stock.Reason, wantKey uuid.UUID, wantEvidence string) {
	t.Helper()
	var (
		gotPrincipal uuid.UUID
		gotKey       uuid.UUID
		gotOutcome   string
		gotReason    string
		gotEvidence  string
	)
	if err := e.invAdmin.QueryRow(ctx, `SELECT principal_id, request_key, outcome, reason, evidence_ref
		FROM app.stock_reservation_decision
		WHERE tenant_id = $1 AND reservation_id = $2`, tenant, resID).Scan(&gotPrincipal, &gotKey, &gotOutcome, &gotReason, &gotEvidence); err != nil {
		t.Fatalf("missing decision for %s: %v", resID, err)
	}
	if gotPrincipal != e.sagaPrincipal || gotKey != wantKey || stock.Outcome(gotOutcome) != wantOutcome ||
		stock.Reason(gotReason) != wantReason || gotEvidence != wantEvidence {
		t.Fatalf("decision mismatch for %s: principal=%s key=%s outcome=%s reason=%s evidence=%s",
			resID, gotPrincipal, gotKey, gotOutcome, gotReason, gotEvidence)
	}
}

func (e *sagaEnv) assertNoDecision(t *testing.T, ctx context.Context, tenant, resID uuid.UUID) {
	t.Helper()
	var exists bool
	if err := e.invAdmin.QueryRow(ctx, `SELECT EXISTS (
		SELECT FROM app.stock_reservation_decision WHERE tenant_id = $1 AND reservation_id = $2
	)`, tenant, resID).Scan(&exists); err != nil {
		t.Fatal(err)
	}
	if exists {
		t.Fatalf("unexpected decision for open reservation %s", resID)
	}
}

func (e *sagaEnv) assertInboxRow(t *testing.T, ctx context.Context, eventID, resID uuid.UUID) uint64 {
	t.Helper()
	var (
		ceSubject string
		seq       uint64
	)
	if err := e.invAdmin.QueryRow(ctx, `SELECT ce_subject, stream_sequence
		FROM app.inbox WHERE logical_consumer = $1 AND event_id = $2`,
		subscriber.LogicalConsumer, eventID).Scan(&ceSubject, &seq); err != nil {
		t.Fatalf("missing app.inbox row for %s: %v", eventID, err)
	}
	if ceSubject != resID.String() || seq == 0 {
		t.Fatalf("unexpected app.inbox row for %s: ce_subject=%q seq=%d", eventID, ceSubject, seq)
	}
	return seq
}

func (e *sagaEnv) paymentOutcomeEventID(t *testing.T, ctx context.Context, paymentID string) uuid.UUID {
	t.Helper()
	var id uuid.UUID
	if err := e.payAdmin.QueryRow(ctx, "SELECT outcome_event_id FROM app.payments WHERE payment_id = $1", paymentID).Scan(&id); err != nil {
		t.Fatalf("read outcome_event_id for %s: %v", paymentID, err)
	}
	return id
}

func (e *sagaEnv) assertPaymentRows(t *testing.T, ctx context.Context, paymentID, wantStatus string, wantFacts, wantOutbox int) {
	t.Helper()
	var (
		gotStatus string
		facts     int
		outboxCnt int
	)
	if err := e.payAdmin.QueryRow(ctx, `SELECT
		(SELECT status FROM app.payments WHERE payment_id = $1),
		(SELECT count(*) FROM app.payment_facts WHERE payment_id = $1),
		(SELECT count(*) FROM app.outbox_publication op
		 JOIN app.payments p ON p.outcome_event_id = op.event_id
		 WHERE p.payment_id = $1)`, paymentID).Scan(&gotStatus, &facts, &outboxCnt); err != nil {
		t.Fatal(err)
	}
	if gotStatus != wantStatus || facts != wantFacts || outboxCnt != wantOutbox {
		t.Fatalf("payment %s state=%s (want %s), facts=%d (want %d), outbox=%d (want %d)",
			paymentID, gotStatus, wantStatus, facts, wantFacts, outboxCnt, wantOutbox)
	}
}

func (e *sagaEnv) assertSimulatorExact(t *testing.T, ctx context.Context, resID uuid.UUID, wantCommands, wantInquiries, wantDebits int) {
	t.Helper()
	commands, inquiries, debits, err := e.sim.CountsForReservation(ctx, resID.String())
	if err != nil {
		t.Fatal(err)
	}
	if commands != wantCommands || inquiries != wantInquiries || debits != wantDebits {
		t.Fatalf("simulator for %s: commands=%d (want %d), inquiries=%d (want %d), debits=%d (want %d)",
			resID, commands, wantCommands, inquiries, wantInquiries, debits, wantDebits)
	}
}

func (e *sagaEnv) consumerDelivered(t *testing.T, ctx context.Context) uint64 {
	t.Helper()
	observer, err := jetstream.Open(ctx, e.brk.Config(broker.Recovery))
	if err != nil {
		t.Fatal(err)
	}
	defer observer.Conn.Close()
	obsCons, err := observer.JS.Consumer(ctx, subscriber.Stream, subscriber.DefaultDurable)
	if err != nil {
		t.Fatal(err)
	}
	info, err := obsCons.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return info.Delivered.Consumer
}

func (e *sagaEnv) waitConsumerIdle(t *testing.T, ctx context.Context, minDelivered uint64) js.ConsumerInfo {
	t.Helper()
	observer, err := jetstream.Open(ctx, e.brk.Config(broker.Recovery))
	if err != nil {
		t.Fatal(err)
	}
	defer observer.Conn.Close()
	obsCons, err := observer.JS.Consumer(ctx, subscriber.Stream, subscriber.DefaultDurable)
	if err != nil {
		t.Fatal(err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	pending := errors.New("consumer not idle")
	var last *js.ConsumerInfo
	info, err := backoff.Retry(waitCtx, func() (js.ConsumerInfo, error) {
		cur, infoErr := obsCons.Info(waitCtx)
		if infoErr != nil {
			return js.ConsumerInfo{}, backoff.Permanent(infoErr)
		}
		last = cur
		if cur.NumAckPending == 0 && cur.NumPending == 0 && cur.Delivered.Consumer >= minDelivered {
			return *cur, nil
		}
		return js.ConsumerInfo{}, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(50*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatalf("consumer did not become idle (want delivered >= %d): err=%v last=%+v", minDelivered, err, last)
	}
	return info
}

func (e *sagaEnv) publishMissedRelease(t *testing.T, ctx context.Context, sku string) (stock.Reservation, string, uuid.UUID, uint64) {
	t.Helper()
	r1 := e.reserveSKU(t, ctx, e.buyer, sku)
	p1 := uuid.NewV7().String()
	eventID := uuid.NewV7()
	msg, err := outcome.Encode(payworker.Outcome{
		EventID: eventID.String(), TenantID: e.tenant.String(), PaymentID: p1,
		ReservationID: r1.ID.String(), OrderID: r1.OrderID.String(), Status: provider.StatusDeclined,
		DeclineCode: "expired_before_dispatch", EvidenceSource: payworker.EvidencePreSendRejected,
		DecidedAt: time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	pubClient, err := jetstream.Open(ctx, e.brk.Config(broker.Publisher))
	if err != nil {
		t.Fatal(err)
	}
	defer pubClient.Conn.Close()
	ack, err := pubClient.Publish(ctx, subscriber.Stream, &nats.Msg{
		Subject: msg.Subject, Header: msg.Header, Data: msg.Data,
	})
	if err != nil {
		t.Fatal(err)
	}
	return r1, p1, eventID, ack.Sequence
}

func (e *sagaEnv) captureMissedRelease(t *testing.T, ctx context.Context, cfg, consumer, generation string, eventID uuid.UUID, sequence uint64, flags ...string) string {
	t.Helper()
	args := append([]string{"-f", cfg, "-window", "0s"}, flags...)
	recOut, err := exec.CommandContext(ctx, e.invReconcileBin, args...).CombinedOutput()
	if err != nil {
		t.Fatalf("inventory-inbox-reconcile failed: %v\n%s", err, recOut)
	}
	var recRep reconcile.Report
	if err := json.Unmarshal(recOut, &recRep); err != nil {
		t.Fatalf("parse reconcile report: %v\n%s", err, recOut)
	}
	if recRep.Captured != 1 || recRep.OpenRanges != 0 || recRep.Generation != generation {
		t.Fatalf("expected reconcile to capture exactly 1 missed release seq=%d with 0 open ranges, report=%+v", sequence, recRep)
	}
	var caseID string
	if err := e.invAdmin.QueryRow(ctx, `SELECT quarantine_id::text FROM app.inbox_quarantine
		WHERE event_id = $1 AND failure_code = 'missing' AND logical_consumer = $2
		AND stream_generation = $3 AND stream_sequence = $4`, eventID, consumer, generation, sequence).Scan(&caseID); err != nil {
		t.Fatalf("missing quarantined case for %s: %v", eventID, err)
	}
	return caseID
}

func (e *sagaEnv) runRedrive(t *testing.T, ctx context.Context, consumer, caseID string) ([]byte, error) {
	t.Helper()
	redriveCfgPath := writeJSONConfig(t, "redrive.json", map[string]any{
		"Postgres": e.cluster.Config("inventory_worker"),
		"Approval": redrive.Approval{
			ID: uuid.NewV7().String(), Actor: "ops-inv", Consumer: consumer,
			CaseID: caseID, Action: redrive.ActionRedrive, Reason: "redrive captured missed release", Budget: 1,
		},
	})
	return exec.CommandContext(ctx, e.invRedriveBin, "-f", redriveCfgPath).CombinedOutput()
}

func (e *sagaEnv) redriveRelease(t *testing.T, ctx context.Context, consumer, caseID string) {
	t.Helper()
	redriveOut, err := e.runRedrive(t, ctx, consumer, caseID)
	if err != nil {
		t.Fatalf("inventory-inbox-redrive failed: %v\n%s", err, redriveOut)
	}
	var redriveRep redrive.Report
	if err := json.Unmarshal(redriveOut, &redriveRep); err != nil {
		t.Fatalf("parse redrive report: %v\n%s", err, redriveOut)
	}
	if redriveRep.State != redrive.StateResolvedRedriven || redriveRep.Starts != 1 || redriveRep.CaseID != caseID {
		t.Fatalf("unexpected redrive report: %+v", redriveRep)
	}
}

type deliveryBetweenReads struct {
	pgx.Tx
	reads   int
	deliver func()
}

func (tx *deliveryBetweenReads) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	tx.reads++
	if tx.reads == 2 {
		tx.deliver()
	}
	return tx.Tx.QueryRow(ctx, sql, args...)
}

func TestInventoryPaymentsSaga(t *testing.T) {
	e := newSagaEnv(t)
	t.Run("reservation_request_identity_and_diagnostic_readers_are_least_privilege", e.testLeastPrivilegeDiagnosticReaders)
	t.Run("success_with_lost_charge_reply", e.testSuccessWithLostChargeReply)
	t.Run("stop_after_release_commit_before_ack", e.testStopAfterReleaseCommitBeforeAck)
	t.Run("uncertainty_outlives_pay_by_and_operator_continues", e.testUncertaintyOutlivesPayBy)
	t.Run("stale_r1_outcome_after_r2_takes_unit", e.testStaleR1OutcomeAfterR2TakesUnit)
	t.Run("delivery_commits_during_match", e.testDeliveryCommitsDuringMatch)
	t.Run("inbox_rejects_padded_registration", e.testInboxRejectsPaddedRegistration)
	t.Run("inbox_reconcile_and_redrive_complete_missed_release", e.testInboxReconcileAndRedriveMissedRelease)
	t.Run("inbox_reconcile_and_redrive_historical_consumer", e.testInboxReconcileAndRedriveHistoricalConsumer)
	e.testSubscriberStartupConnectionCleanup(t)
}

func (e *sagaEnv) testLeastPrivilegeDiagnosticReaders(t *testing.T) {
	ctx := t.Context()
	for _, query := range []string{
		"SELECT principal_id FROM app.stock_reservation LIMIT 0",
		"SELECT request_key FROM app.stock_reservation LIMIT 0",
	} {
		_, err := e.invWorkerPool.Exec(ctx, query)
		if pgErr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgErr.Code != pgerrcode.InsufficientPrivilege {
			t.Errorf("inventory_worker %q got %v, want insufficient privilege", query, err)
		}
	}
	assertDenied := func(conn *pgx.Conn, queries ...string) {
		t.Helper()
		for _, query := range queries {
			_, err := conn.Exec(ctx, query)
			if pgErr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgErr.Code != pgerrcode.InsufficientPrivilege {
				t.Errorf("diagnostic reader %q got %v, want insufficient privilege", query, err)
			}
		}
	}
	assertDenied(e.payRO,
		"SELECT payment_token FROM app.payments",
		"SELECT args FROM app.river_job",
		"SELECT errors FROM app.river_job",
		"SELECT reason FROM app.payment_recovery",
		"UPDATE app.payments SET status = 'declined'",
	)
	assertDenied(e.invRO,
		"SELECT principal_id FROM app.stock_reservation",
		"SELECT request_key FROM app.stock_reservation_decision",
		"SELECT evidence_ref FROM app.stock_reservation_decision",
		"SELECT original_payload FROM app.inbox_quarantine",
		"SELECT reason FROM app.inbox_recovery",
		"UPDATE app.stock_item SET available = 999",
	)
}

func (e *sagaEnv) testSuccessWithLostChargeReply(t *testing.T) {
	ctx := t.Context()
	sku := "SAGA-SUCCESS-LOST-1"
	r1 := e.reserveSKU(t, ctx, e.buyer, sku)
	orderID := r1.OrderID
	e.assertStock(t, ctx, e.tenant, sku, 1, 0)
	assertSignal(t, e.invRO, `SELECT decision_outcome IS NULL AND decision_event_id IS NULL
		AND sku = $4 AND quantity = 1 AND sku_available = 0 AND held_for IS NOT NULL
		FROM diagnostics.inventory_saga WHERE tenant_id = $1 AND reservation_id = $2 AND order_id = $3`,
		e.tenant, r1.ID, orderID, sku)
	assertSignal(t, e.payRO, `SELECT NOT EXISTS (SELECT FROM diagnostics.payments_saga
		WHERE tenant_id = $1 AND reservation_id = $2 AND order_id = $3)`, e.tenant, r1.ID, orderID)

	const token = "tok_synth_secret_s1"
	p1 := uuid.NewV7().String()
	committed := make(chan struct{})
	e.sim.QueueCharge(p1, paymenttest.ChargeAction{DropAfterCommit: true, Committed: committed})
	e.startPayment(t, ctx, e.buyer, r1, p1, 2500, token, time.Now().UTC().Add(5*time.Minute))

	providerCfg := e.sim.Config()
	providerCfg.ProviderName = strings.Repeat("x", 65)
	startup, stop := context.WithTimeout(ctx, 5*time.Second)
	out, err := exec.CommandContext(startup, e.payWorkerBin, "-f", e.paymentsWorkerConfig(t, providerCfg)).CombinedOutput()
	stop()
	e.assertSimulatorExact(t, ctx, r1.ID, 0, 0, 0)
	e.assertPaymentRows(t, ctx, p1, "pending", 0, 0)
	if err == nil || !strings.Contains(string(out), jobenqueue.ErrConfig.Error()) {
		t.Fatalf("65-byte provider name startup got err=%v out=%q", err, out)
	}

	providerCfg.ProviderName = strings.Repeat("x", 64)
	workerCfg := e.paymentsWorkerConfig(t, providerCfg)
	beforeDelivered := e.consumerDelivered(t, ctx)
	w1 := startSagaProc(t, e.payWorkerBin, "-f", workerCfg)
	select {
	case <-committed:
	case <-time.After(10 * time.Second):
		t.Fatal("simulator charge did not commit")
	}
	e.waitCond(t, e.payAdmin, "SELECT status = 'uncertain' FROM app.payments WHERE payment_id = $1", p1)
	stopSagaProc(t, w1)

	var (
		jobState   string
		jobAttempt int
	)
	if err := e.payAdmin.QueryRow(ctx, `SELECT state::text, attempt FROM app.river_job
		WHERE queue = 'payments' AND args->>'payment_id' = $1`, p1).Scan(&jobState, &jobAttempt); err != nil {
		t.Fatal(err)
	}
	if jobAttempt != 1 || (jobState != "retryable" && jobState != "available") {
		t.Fatalf("expected attempt 1 scheduled for automatic retry, got state=%q attempt=%d", jobState, jobAttempt)
	}
	e.assertSimulatorExact(t, ctx, r1.ID, 1, 0, 1)
	e.assertPaymentRows(t, ctx, p1, "uncertain", 0, 0)
	e.assertNoDecision(t, ctx, e.tenant, r1.ID)
	e.assertStock(t, ctx, e.tenant, sku, 1, 0)
	assertSignal(t, e.payRO, `SELECT payment_id = $4 AND status = 'uncertain' AND dispatch_count = 1 AND inquiry_count = 0
		AND uncertain_since IS NOT NULL AND outcome_event_id IS NULL AND fact_event_id IS NULL AND outbox_job_id IS NULL
		AND strpos(to_jsonb(p)::text, $5) = 0
		AND NOT (to_jsonb(p) ?| ARRAY['principal_id', 'provider_charge_id', 'last_error_code', 'args', 'errors'])
		FROM diagnostics.payments_saga p WHERE tenant_id = $1 AND reservation_id = $2 AND order_id = $3`,
		e.tenant, r1.ID, orderID, p1, token)

	w2 := startSagaProc(t, e.payWorkerBin, "-f", workerCfg)
	relay := startSagaProc(t, e.payRelayBin, "-f", e.paymentsRelayConfig(t))
	sub := startSagaProc(t, e.invSubBin, "-f", e.inventorySubscriberConfig(t))

	e.waitCond(t, e.invAdmin, "SELECT EXISTS (SELECT FROM app.stock_reservation_decision WHERE tenant_id = $1 AND reservation_id = $2)", e.tenant, r1.ID)
	e.waitCond(t, e.payRO, "SELECT outbox_job_state = 'completed' FROM diagnostics.payments_saga WHERE payment_id = $1", p1)
	e.waitConsumerIdle(t, ctx, beforeDelivered+1)
	stopSagaProc(t, w2)
	stopSagaProc(t, relay)
	stopSagaProc(t, sub)

	eventID := e.paymentOutcomeEventID(t, ctx, p1)
	e.assertSimulatorExact(t, ctx, r1.ID, 1, 1, 1)
	e.assertPaymentRows(t, ctx, p1, "succeeded", 1, 1)
	e.assertDecision(t, ctx, e.tenant, r1.ID, stock.OutcomeConfirmed, stock.ReasonPaymentSettled, eventID, "payment:"+p1+":"+eventID.String())
	e.assertStock(t, ctx, e.tenant, sku, 1, 0)
	seq := e.assertInboxRow(t, ctx, eventID, r1.ID)

	assertSignal(t, e.payRO, `SELECT status = 'succeeded' AND fact_outcome = 'succeeded' AND fact_event_id = $4
		AND outcome_event_id = $4 AND outbox_job_state = 'completed' AND outbox_stream = 'PAYMENTS' AND outbox_sequence::bigint = $5
		FROM diagnostics.payments_saga WHERE tenant_id = $1 AND reservation_id = $2 AND order_id = $3`,
		e.tenant, r1.ID, orderID, eventID, seq)
	assertSignal(t, e.payRO, "SELECT NOT EXISTS (SELECT FROM diagnostics.outbox_payments WHERE event_id = $1)", eventID)
	assertSignal(t, e.invRO, `SELECT r.decision_event_id = $4 AND r.decision_outcome = 'confirmed' AND r.decision_reason = 'payment_settled'
		AND r.sku_available = 0 AND r.quantity = 1 AND r.held_for IS NULL
		AND NOT (to_jsonb(r) ?| ARRAY['principal_id', 'request_key', 'evidence_ref'])
		AND i.stream = 'PAYMENTS' AND i.stream_generation = 'g1' AND i.stream_sequence = $5
		FROM diagnostics.inventory_saga r JOIN diagnostics.inbox_receipts i
		  ON i.event_id = r.decision_event_id AND i.logical_consumer = 'inventory.payment_outcome'
		WHERE r.tenant_id = $1 AND r.reservation_id = $2 AND r.order_id = $3`,
		e.tenant, r1.ID, orderID, eventID, seq)

	if _, err := e.payAdmin.Exec(ctx, `DELETE FROM app.river_job WHERE state = 'completed' AND id = (
		SELECT job_id FROM app.outbox_publication WHERE event_id = $1)`, eventID); err != nil {
		t.Fatal(err)
	}
	assertSignal(t, e.payRO, `SELECT fact_outcome = 'succeeded' AND outbox_job_id IS NOT NULL
		AND outbox_job_state IS NULL AND outbox_stream IS NULL AND outbox_sequence IS NULL
		FROM diagnostics.payments_saga WHERE fact_event_id = $1`, eventID)

	var (
		tokenCleared   bool
		factOutcome    string
		factEvidence   string
		factProvider   string
		jobContainsTok bool
	)
	if err := e.payAdmin.QueryRow(ctx, `SELECT
		(SELECT payment_token IS NULL FROM app.payments WHERE payment_id = $1),
		(SELECT outcome FROM app.payment_facts WHERE payment_id = $1),
		(SELECT evidence_source FROM app.payment_facts WHERE payment_id = $1),
		(SELECT provider_name FROM app.payment_facts WHERE payment_id = $1),
		EXISTS (SELECT FROM app.river_job WHERE args::text LIKE '%' || $2 || '%' OR metadata::text LIKE '%' || $2 || '%' OR errors::text LIKE '%' || $2 || '%')`,
		p1, token).Scan(&tokenCleared, &factOutcome, &factEvidence, &factProvider, &jobContainsTok); err != nil {
		t.Fatal(err)
	}
	if factProvider != providerCfg.ProviderName || !tokenCleared || factOutcome != "succeeded" || factEvidence != payworker.EvidenceProviderInquiry || jobContainsTok {
		t.Fatalf("unexpected payment artifact state: provider=%q tokenCleared=%v fact=(%s,%s) jobLeak=%v",
			factProvider, tokenCleared, factOutcome, factEvidence, jobContainsTok)
	}
	recClient, err := jetstream.Open(ctx, e.brk.Config(broker.Recovery))
	if err != nil {
		t.Fatal(err)
	}
	defer recClient.Conn.Close()
	payStream, err := recClient.JS.Stream(ctx, subscriber.Stream)
	if err != nil {
		t.Fatal(err)
	}
	rawStreamMsg, err := payStream.GetMsg(ctx, seq)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(rawStreamMsg.Data, []byte(token)) {
		t.Fatal("payment token leaked into JetStream message payload")
	}
	for _, vals := range rawStreamMsg.Header {
		for _, v := range vals {
			if strings.Contains(v, token) {
				t.Fatal("payment token leaked into JetStream message header")
			}
		}
	}

	applyConfirmed, err := subscriber.NewApply(e.sagaPrincipal, subscriber.AuthorizePrincipal(e.sagaPrincipal))
	if err != nil {
		t.Fatal(err)
	}
	conflictIDs := make([]uuid.UUID, 0, 3)
	for i, out := range []payworker.Outcome{
		{
			TenantID: e.tenant.String(), PaymentID: p1, ReservationID: r1.ID.String(), OrderID: orderID.String(),
			Status: provider.StatusDeclined, ProviderName: "simpay", ProviderChargeID: "chg_late_decline_confirmed",
			DeclineCode: "reversed", EvidenceSource: payworker.EvidenceProviderInquiry, DecidedAt: time.Now().UTC(),
		},
		{
			TenantID: e.tenant.String(), PaymentID: p1, ReservationID: r1.ID.String(), OrderID: uuid.NewV7().String(),
			Status: provider.StatusSucceeded, ProviderName: "simpay", ProviderChargeID: "chg_wrong_order",
			EvidenceSource: payworker.EvidenceProviderInquiry, DecidedAt: time.Now().UTC(),
		},
		{
			TenantID: e.tenant.String(), PaymentID: p1, ReservationID: uuid.NewV7().String(), OrderID: orderID.String(),
			Status: provider.StatusDeclined, ProviderName: "simpay", ProviderChargeID: "chg_unknown_res",
			DeclineCode: "card_declined", EvidenceSource: payworker.EvidenceProviderInquiry, DecidedAt: time.Now().UTC(),
		},
	} {
		cid := uuid.NewV7()
		out.EventID = cid.String()
		conflictIDs = append(conflictIDs, cid)
		msg, err := outcome.Encode(out)
		if err != nil {
			t.Fatal(err)
		}
		if err := inbox.Process(ctx, e.invWorkerPool, inbox.Delivery{
			LogicalConsumer: subscriber.LogicalConsumer, Stream: subscriber.Stream,
			Generation: "g1-direct", Sequence: uint64(i + 1), Message: msg,
		}, applyConfirmed); !errors.Is(err, inbox.ErrQuarantined) {
			t.Fatalf("conflict outcome %d = %v, want ErrQuarantined", i, err)
		}
	}
	var confirmedConflicts int
	if err := e.invAdmin.QueryRow(ctx, `SELECT count(*) FROM app.inbox_quarantine
		WHERE event_id IN ($1, $2, $3) AND failure_code = 'conflict'`,
		conflictIDs[0], conflictIDs[1], conflictIDs[2]).Scan(&confirmedConflicts); err != nil {
		t.Fatal(err)
	}
	if confirmedConflicts != 3 {
		t.Fatalf("expected 3 conflict quarantine rows for confirmed/mismatched/unknown outcomes, got %d", confirmedConflicts)
	}
	e.assertDecision(t, ctx, e.tenant, r1.ID, stock.OutcomeConfirmed, stock.ReasonPaymentSettled, eventID, "payment:"+p1+":"+eventID.String())
	e.assertStock(t, ctx, e.tenant, sku, 1, 0)
}

func (e *sagaEnv) testStopAfterReleaseCommitBeforeAck(t *testing.T) {
	ctx := t.Context()
	sku := "SAGA-LOST-ACK-1"
	r1 := e.reserveSKU(t, ctx, e.buyer, sku)
	orderID := r1.OrderID
	p1 := uuid.NewV7().String()
	e.sim.QueueCharge(p1, paymenttest.ChargeAction{DeclineCode: "card_declined"})
	e.startPayment(t, ctx, e.buyer, r1, p1, 1800, "tok_synth_ok", time.Now().UTC().Add(5*time.Minute))

	w := startSagaProc(t, e.payWorkerBin, "-f", e.paymentsWorkerConfig(t, e.sim.Config()))
	relay := startSagaProc(t, e.payRelayBin, "-f", e.paymentsRelayConfig(t))
	e.waitCond(t, e.payAdmin, `SELECT EXISTS (
		SELECT FROM app.river_job j
		JOIN app.payments p ON p.outcome_event_id::text = j.args->>'event_id'
		WHERE p.payment_id = $1 AND j.queue = 'publish' AND j.state = 'completed'
	)`, p1)
	stopSagaProc(t, w)
	stopSagaProc(t, relay)

	eventID := e.paymentOutcomeEventID(t, ctx, p1)

	jsClient, err := jetstream.Open(ctx, e.brk.Config(broker.Subscriber))
	if err != nil {
		t.Fatal(err)
	}
	cons, err := jsClient.Bind(ctx, jetstream.ConsumerSpec{Stream: subscriber.Stream, Durable: subscriber.DefaultDurable, Subject: subscriber.PaymentOutcome.Subject, HandlerBudget: inbox.HandlerBudget})
	if err != nil {
		jsClient.Conn.Close()
		t.Fatal(err)
	}
	batch, err := cons.Fetch(1, js.FetchMaxBytes(cons.CachedInfo().Config.MaxRequestMaxBytes), js.FetchMaxWait(2*time.Second))
	if err != nil {
		jsClient.Conn.Close()
		t.Fatal(err)
	}
	rawMsg := <-batch.Messages()
	if rawMsg == nil {
		jsClient.Conn.Close()
		t.Fatalf("expected published payment outcome delivery: %v", batch.Error())
	}
	md, err := rawMsg.Metadata()
	if err != nil {
		jsClient.Conn.Close()
		t.Fatal(err)
	}
	d := inbox.Delivery{
		LogicalConsumer: subscriber.LogicalConsumer,
		Stream:          md.Stream,
		Generation:      "g1",
		Sequence:        md.Sequence.Stream,
		Message:         event.Message{Subject: rawMsg.Subject(), Header: rawMsg.Headers(), Data: rawMsg.Data()},
	}
	apply, err := subscriber.NewApply(e.sagaPrincipal, subscriber.AuthorizePrincipal(e.sagaPrincipal))
	if err != nil {
		jsClient.Conn.Close()
		t.Fatal(err)
	}
	if err := inbox.Process(ctx, e.invWorkerPool, d, apply); err != nil {
		jsClient.Conn.Close()
		t.Fatalf("first release inbox.Process failed: %v", err)
	}
	jsClient.Conn.Close()

	e.assertInboxRow(t, ctx, eventID, r1.ID)
	e.assertDecision(t, ctx, e.tenant, r1.ID, stock.OutcomeReleased, stock.ReasonPaymentDeclined, eventID, "payment:"+p1+":"+eventID.String())
	e.assertStock(t, ctx, e.tenant, sku, 1, 1)

	observer, err := jetstream.Open(ctx, e.brk.Config(broker.Recovery))
	if err != nil {
		t.Fatal(err)
	}
	defer observer.Conn.Close()
	obsCons, err := observer.JS.Consumer(ctx, subscriber.Stream, subscriber.DefaultDurable)
	if err != nil {
		t.Fatal(err)
	}
	infoBefore, err := obsCons.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if infoBefore.NumAckPending != 1 {
		t.Fatalf("expected 1 unacknowledged delivery before restart, got %+v", infoBefore)
	}

	sub := startSagaProc(t, e.invSubBin, "-f", e.inventorySubscriberConfig(t))
	infoFinal := e.waitConsumerIdle(t, ctx, infoBefore.Delivered.Consumer+1)
	stopSagaProc(t, sub)
	if infoFinal.NumAckPending != 0 || infoFinal.NumPending != 0 || infoFinal.Delivered.Consumer <= infoBefore.Delivered.Consumer {
		t.Fatalf("redelivery did not acknowledge cleanly: before=%+v final=%+v", infoBefore, infoFinal)
	}

	e.assertStock(t, ctx, e.tenant, sku, 1, 1)
	var quarantineCount int
	if err := e.invAdmin.QueryRow(ctx, "SELECT count(*) FROM app.inbox_quarantine WHERE event_id = $1", eventID).Scan(&quarantineCount); err != nil {
		t.Fatal(err)
	}
	if quarantineCount != 0 {
		t.Fatalf("valid redelivery was quarantined: count=%d", quarantineCount)
	}

	replayed, err := e.invStore.Release(ctx, stock.Actor{TenantID: e.tenant, PrincipalID: e.sagaPrincipal}, stock.DecisionRequest{
		ReservationID: r1.ID, OrderID: orderID, Key: eventID,
		Reason: stock.ReasonPaymentDeclined, EvidenceRef: "payment:" + p1 + ":" + eventID.String(),
	})
	if err != nil || !replayed.Replayed || replayed.Outcome != stock.OutcomeReleased {
		t.Fatalf("direct Release replay got dec=%+v err=%v, want Replayed released", replayed, err)
	}
	e.assertStock(t, ctx, e.tenant, sku, 1, 1)
}

func (e *sagaEnv) testUncertaintyOutlivesPayBy(t *testing.T) {
	ctx := t.Context()
	sku := "SAGA-UNCERTAIN-DEADLINE-1"
	r1 := e.reserveSKU(t, ctx, e.buyer, sku)
	orderID := r1.OrderID
	p1 := uuid.NewV7().String()
	e.sim.QueueCharge(p1, paymenttest.ChargeAction{DropAfterCommit: true})
	e.sim.QueueInquiry(p1, paymenttest.InquiryAction{Status: 503, ErrorCode: "gateway_down"})
	e.startPayment(t, ctx, e.buyer, r1, p1, 4200, "tok_synth_ok", time.Now().UTC().Add(5*time.Minute))
	if _, err := e.payAdmin.Exec(ctx, "UPDATE app.river_job SET max_attempts = 2 WHERE queue = 'payments' AND args->>'payment_id' = $1", p1); err != nil {
		t.Fatal(err)
	}

	w1 := startSagaProc(t, e.payWorkerBin, "-f", e.paymentsWorkerConfig(t, e.sim.Config()))
	e.waitCond(t, e.payAdmin, "SELECT status = 'uncertain' FROM app.payments WHERE payment_id = $1", p1)
	stopSagaProc(t, w1)
	e.assertSimulatorExact(t, ctx, r1.ID, 1, 0, 1)

	if _, err := e.payAdmin.Exec(ctx, "UPDATE app.payments SET pay_by = now() - interval '1 second' WHERE payment_id = $1", p1); err != nil {
		t.Fatal(err)
	}
	if _, err := e.payAdmin.Exec(ctx, "UPDATE app.river_job SET state = 'available', scheduled_at = now() WHERE queue = 'payments' AND args->>'payment_id' = $1", p1); err != nil {
		t.Fatal(err)
	}

	w2 := startSagaProc(t, e.payWorkerBin, "-f", e.paymentsWorkerConfig(t, e.sim.Config()))
	relayOpen := startSagaProc(t, e.payRelayBin, "-f", e.paymentsRelayConfig(t))
	subOpen := startSagaProc(t, e.invSubBin, "-f", e.inventorySubscriberConfig(t))
	e.waitCond(t, e.payAdmin, `SELECT EXISTS (
		SELECT FROM app.payments p
		JOIN app.river_job j ON j.queue = 'payments' AND j.args->>'payment_id' = p.payment_id::text
		WHERE p.payment_id = $1 AND p.status = 'needs_reconciliation' AND j.state = 'cancelled' AND j.attempt = 2
	)`, p1)
	stopSagaProc(t, w2)
	stopSagaProc(t, relayOpen)
	stopSagaProc(t, subOpen)

	e.assertSimulatorExact(t, ctx, r1.ID, 1, 1, 1)
	e.assertPaymentRows(t, ctx, p1, "needs_reconciliation", 0, 0)
	e.assertNoDecision(t, ctx, e.tenant, r1.ID)
	e.assertStock(t, ctx, e.tenant, sku, 1, 0)

	inspected := e.runPaymentRecover(t, ctx, payrecover.Approval{
		ID: uuid.NewV7().String(), PaymentID: p1, Action: payrecover.ActionInspect,
		Actor: "ops-saga", Reason: "inspect overdue uncertain payment",
	})
	if inspected.Status != "needs_reconciliation" || !inspected.HadUncertain || inspected.WithinPayWindow ||
		inspected.ReservationID != r1.ID.String() || inspected.OrderID != orderID.String() || inspected.LastErrorCode == "" {
		t.Fatalf("unexpected inspect report: %+v", inspected)
	}
	assertSignal(t, e.payRO, `SELECT payment_id = $4 AND status = $5 AND dispatch_count = $6 AND inquiry_count = $7
		AND uncertain_since IS NOT DISTINCT FROM $8 AND payment_job_state = $9
		FROM diagnostics.payments_saga WHERE tenant_id = $1 AND reservation_id = $2 AND order_id = $3`,
		e.tenant, r1.ID, orderID, p1, inspected.Status, inspected.DispatchCount, inspected.InquiryCount, inspected.UncertainSince, inspected.JobState)

	charges, err := e.sim.ChargesForReference(ctx, p1)
	if err != nil || len(charges) != 1 || charges[0].Status != "succeeded" {
		t.Fatalf("unexpected simulator charges: %+v err=%v", charges, err)
	}
	confirmed := e.runPaymentRecover(t, ctx, payrecover.Approval{
		ID: uuid.NewV7().String(), PaymentID: p1, Action: payrecover.ActionConfirmSucceeded,
		Actor: "ops-saga", Reason: "provider verified settled charge", EvidenceRef: "inc-saga-01",
		ExpectedStatus: inspected.Status, ExpectedDispatchCount: inspected.DispatchCount, ExpectedInquiryCount: inspected.InquiryCount,
		ExpectedJobState: inspected.JobState, ExpectedJobAttempt: inspected.JobAttempt,
		ProviderName: "simpay", ProviderChargeID: charges[0].ID, RequireProviderCheck: true,
	})
	if confirmed.Status != "succeeded" || confirmed.OutcomeEventID == "" {
		t.Fatalf("unexpected confirm_succeeded report: %+v", confirmed)
	}
	assertSignal(t, e.payRO, `SELECT p.fact_outcome = 'succeeded' AND p.fact_event_id = $4 AND p.outcome_event_id = $4
		AND p.outbox_job_state = 'available' AND p.outbox_sequence IS NULL AND b.job_state = 'available'
		FROM diagnostics.payments_saga p JOIN diagnostics.outbox_payments b
		  ON b.event_id = p.fact_event_id AND b.job_id = p.outbox_job_id
		WHERE p.tenant_id = $1 AND p.reservation_id = $2 AND p.order_id = $3`,
		e.tenant, r1.ID, orderID, confirmed.OutcomeEventID)

	beforeConfirmedDelivered := e.consumerDelivered(t, ctx)
	relay := startSagaProc(t, e.payRelayBin, "-f", e.paymentsRelayConfig(t))
	sub := startSagaProc(t, e.invSubBin, "-f", e.inventorySubscriberConfig(t))
	e.waitCond(t, e.invAdmin, "SELECT EXISTS (SELECT FROM app.stock_reservation_decision WHERE tenant_id = $1 AND reservation_id = $2)", e.tenant, r1.ID)
	e.waitConsumerIdle(t, ctx, beforeConfirmedDelivered+1)
	stopSagaProc(t, relay)
	stopSagaProc(t, sub)

	eventID := uuid.MustParse(confirmed.OutcomeEventID)
	e.assertSimulatorExact(t, ctx, r1.ID, 1, 2, 1)
	e.assertPaymentRows(t, ctx, p1, "succeeded", 1, 1)
	e.assertInboxRow(t, ctx, eventID, r1.ID)
	e.assertDecision(t, ctx, e.tenant, r1.ID, stock.OutcomeConfirmed, stock.ReasonPaymentSettled, eventID, "payment:"+p1+":"+eventID.String())
	e.assertStock(t, ctx, e.tenant, sku, 1, 0)

	skuDecline := "SAGA-UNCERTAIN-OP-DECLINE-1"
	rDec := e.reserveSKU(t, ctx, e.buyer, skuDecline)
	pDec := uuid.NewV7().String()
	e.sim.QueueCharge(pDec, paymenttest.ChargeAction{DeclineCode: "fraud_suspected", DropAfterCommit: true})
	e.startPayment(t, ctx, e.buyer, rDec, pDec, 3100, "tok_synth_ok", time.Now().UTC().Add(5*time.Minute))
	noLookupCfg := e.sim.Config()
	noLookupCfg.DisableLookupByRef = true
	wDec := startSagaProc(t, e.payWorkerBin, "-f", e.paymentsWorkerConfig(t, noLookupCfg))
	e.waitCond(t, e.payAdmin, "SELECT status = 'needs_reconciliation' FROM app.payments WHERE payment_id = $1", pDec)
	stopSagaProc(t, wDec)
	e.assertNoDecision(t, ctx, e.tenant, rDec.ID)
	e.assertStock(t, ctx, e.tenant, skuDecline, 1, 0)

	decInspected := e.runPaymentRecover(t, ctx, payrecover.Approval{
		ID: uuid.NewV7().String(), PaymentID: pDec, Action: payrecover.ActionInspect,
		Actor: "ops-saga", Reason: "inspect declined uncertain payment",
	})
	decCharges, err := e.sim.ChargesForReference(ctx, pDec)
	if err != nil || len(decCharges) != 1 || decCharges[0].Status != "declined" {
		t.Fatalf("unexpected declined simulator charges: %+v err=%v", decCharges, err)
	}
	decRep := e.runPaymentRecover(t, ctx, payrecover.Approval{
		ID: uuid.NewV7().String(), PaymentID: pDec, Action: payrecover.ActionConfirmDeclined,
		Actor: "ops-saga", Reason: "provider verified terminal decline", EvidenceRef: "inc-saga-02",
		ExpectedStatus: decInspected.Status, ExpectedDispatchCount: decInspected.DispatchCount, ExpectedInquiryCount: decInspected.InquiryCount,
		ExpectedJobState: decInspected.JobState, ExpectedJobAttempt: decInspected.JobAttempt,
		ProviderName: "simpay", ProviderChargeID: decCharges[0].ID, DeclineCode: "fraud_suspected", RequireProviderCheck: true,
	})
	beforeDeclinedDelivered := e.consumerDelivered(t, ctx)
	relay2 := startSagaProc(t, e.payRelayBin, "-f", e.paymentsRelayConfig(t))
	sub2 := startSagaProc(t, e.invSubBin, "-f", e.inventorySubscriberConfig(t))
	e.waitCond(t, e.invAdmin, "SELECT EXISTS (SELECT FROM app.stock_reservation_decision WHERE tenant_id = $1 AND reservation_id = $2)", e.tenant, rDec.ID)
	e.waitConsumerIdle(t, ctx, beforeDeclinedDelivered+1)
	stopSagaProc(t, relay2)
	stopSagaProc(t, sub2)

	decEventID := uuid.MustParse(decRep.OutcomeEventID)
	e.assertInboxRow(t, ctx, decEventID, rDec.ID)
	e.assertDecision(t, ctx, e.tenant, rDec.ID, stock.OutcomeReleased, stock.ReasonPaymentDeclined, decEventID, "payment:"+pDec+":"+decEventID.String())
	e.assertStock(t, ctx, e.tenant, skuDecline, 1, 1)
}

func (e *sagaEnv) testStaleR1OutcomeAfterR2TakesUnit(t *testing.T) {
	ctx := t.Context()
	sku := "SAGA-R1-R2-1"
	r1 := e.reserveSKU(t, ctx, e.buyer, sku)
	orderID := r1.OrderID
	p1 := uuid.NewV7().String()
	e.sim.QueueCharge(p1, paymenttest.ChargeAction{DeclineCode: "insufficient_funds"})
	e.startPayment(t, ctx, e.buyer, r1, p1, 1900, "tok_synth_ok", time.Now().UTC().Add(5*time.Minute))

	w := startSagaProc(t, e.payWorkerBin, "-f", e.paymentsWorkerConfig(t, e.sim.Config()))
	relay := startSagaProc(t, e.payRelayBin, "-f", e.paymentsRelayConfig(t))
	sub := startSagaProc(t, e.invSubBin, "-f", e.inventorySubscriberConfig(t))
	e.waitCond(t, e.invAdmin, "SELECT EXISTS (SELECT FROM app.stock_reservation_decision WHERE tenant_id = $1 AND reservation_id = $2)", e.tenant, r1.ID)
	stopSagaProc(t, w)
	stopSagaProc(t, relay)

	eventID1 := e.paymentOutcomeEventID(t, ctx, p1)
	e.assertDecision(t, ctx, e.tenant, r1.ID, stock.OutcomeReleased, stock.ReasonPaymentDeclined, eventID1, "payment:"+p1+":"+eventID1.String())
	e.assertStock(t, ctx, e.tenant, sku, 1, 1)

	if _, err := e.startPaymentTx(ctx, payenqueue.Spec{
		PaymentID: uuid.NewV7().String(), TenantID: e.tenant.String(), PrincipalID: e.buyer.PrincipalID.String(),
		ReservationID: r1.ID.String(), OrderID: orderID.String(), AmountMinor: 1900, Currency: "USD",
		PaymentToken: "tok_synth_retry_old_res", PayBy: time.Now().UTC().Add(5 * time.Minute),
	}); !errors.Is(err, payenqueue.ErrReservationPaymentExists) {
		t.Fatalf("second payment on declined R1 = %v, want ErrReservationPaymentExists", err)
	}

	r2, _, err := e.invStore.Reserve(ctx, e.buyer, stock.ReserveRequest{
		OrderID: orderID, SKU: sku, Quantity: 1, Key: uuid.NewV7(),
	})
	if err != nil {
		t.Fatal(err)
	}
	e.assertStock(t, ctx, e.tenant, sku, 1, 0)

	replayed, err := e.invStore.Release(ctx, stock.Actor{TenantID: e.tenant, PrincipalID: e.sagaPrincipal}, stock.DecisionRequest{
		ReservationID: r1.ID, OrderID: orderID, Key: eventID1,
		Reason: stock.ReasonPaymentDeclined, EvidenceRef: "payment:" + p1 + ":" + eventID1.String(),
	})
	if err != nil || !replayed.Replayed || replayed.Outcome != stock.OutcomeReleased {
		t.Fatalf("stale direct Release replay for R1 failed: dec=%+v err=%v", replayed, err)
	}

	origSeq := e.assertInboxRow(t, ctx, eventID1, r1.ID)
	recClient, err := jetstream.Open(ctx, e.brk.Config(broker.Recovery))
	if err != nil {
		t.Fatal(err)
	}
	defer recClient.Conn.Close()
	payStream, err := recClient.JS.Stream(ctx, subscriber.Stream)
	if err != nil {
		t.Fatal(err)
	}
	origRaw, err := payStream.GetMsg(ctx, origSeq)
	if err != nil {
		t.Fatal(err)
	}
	apply, err := subscriber.NewApply(e.sagaPrincipal, subscriber.AuthorizePrincipal(e.sagaPrincipal))
	if err != nil {
		t.Fatal(err)
	}
	origDelivery := inbox.Delivery{
		LogicalConsumer: subscriber.LogicalConsumer, Stream: subscriber.Stream,
		Generation: "g1", Sequence: origSeq,
		Message: event.Message{Subject: origRaw.Subject, Header: origRaw.Header, Data: origRaw.Data},
	}
	if err := inbox.Process(ctx, e.invWorkerPool, origDelivery, apply); err != nil {
		t.Fatalf("stale exact redelivery of R1 failed: %v", err)
	}
	var dupQuarantine int
	if err := e.invAdmin.QueryRow(ctx, "SELECT count(*) FROM app.inbox_quarantine WHERE event_id = $1", eventID1).Scan(&dupQuarantine); err != nil {
		t.Fatal(err)
	}
	if dupQuarantine != 0 {
		t.Fatalf("exact stale redelivery of R1 was quarantined: %d", dupQuarantine)
	}
	e.assertStock(t, ctx, e.tenant, sku, 1, 0)

	pubClient, err := jetstream.Open(ctx, e.brk.Config(broker.Publisher))
	if err != nil {
		t.Fatal(err)
	}
	defer pubClient.Conn.Close()

	beforeConflictsDelivered := e.consumerDelivered(t, ctx)
	staleDeclineID := uuid.NewV7()
	contradictoryID := uuid.NewV7()
	for _, out := range []payworker.Outcome{
		{
			EventID: staleDeclineID.String(), TenantID: e.tenant.String(), PaymentID: p1,
			ReservationID: r1.ID.String(), OrderID: orderID.String(), Status: provider.StatusDeclined,
			ProviderName: "simpay", ProviderChargeID: "chg_stale_r1", DeclineCode: "insufficient_funds",
			EvidenceSource: payworker.EvidenceProviderInquiry, DecidedAt: time.Now().UTC(),
		},
		{
			EventID: contradictoryID.String(), TenantID: e.tenant.String(), PaymentID: p1,
			ReservationID: r1.ID.String(), OrderID: orderID.String(), Status: provider.StatusSucceeded,
			ProviderName: "simpay", ProviderChargeID: "chg_contradict_r1",
			EvidenceSource: payworker.EvidenceProviderInquiry, DecidedAt: time.Now().UTC(),
		},
	} {
		msg, err := outcome.Encode(out)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pubClient.Publish(ctx, subscriber.Stream, &nats.Msg{
			Subject: msg.Subject, Header: msg.Header, Data: msg.Data,
		}); err != nil {
			t.Fatal(err)
		}
	}

	e.waitCond(t, e.invAdmin, `SELECT count(*) = 2 FROM app.inbox_quarantine
		WHERE event_id IN ($1, $2) AND failure_code = 'conflict'`, staleDeclineID, contradictoryID)
	e.waitConsumerIdle(t, ctx, beforeConflictsDelivered+2)
	stopSagaProc(t, sub)

	e.assertDecision(t, ctx, e.tenant, r1.ID, stock.OutcomeReleased, stock.ReasonPaymentDeclined, eventID1, "payment:"+p1+":"+eventID1.String())
	e.assertNoDecision(t, ctx, e.tenant, r2.ID)
	gotR2, err := e.invStore.Get(ctx, e.buyer, r2.ID)
	if err != nil || gotR2.State != stock.StateReserved {
		t.Fatalf("R2 affected by stale R1 outcomes: %+v err=%v", gotR2, err)
	}
	e.assertStock(t, ctx, e.tenant, sku, 1, 0)

	var conflictCaseID string
	if err := e.invAdmin.QueryRow(ctx, "SELECT quarantine_id::text FROM app.inbox_quarantine WHERE event_id = $1", contradictoryID).Scan(&conflictCaseID); err != nil {
		t.Fatal(err)
	}
	match, err := subscriber.NewMatch(e.sagaPrincipal)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := redrive.Run(ctx, e.invWorkerPool, redrive.Approval{
		ID: uuid.NewV7().String(), Actor: "ops-inv", Consumer: subscriber.LogicalConsumer,
		CaseID: conflictCaseID, Action: redrive.ActionRedrive, Reason: "test conflict refusal", Budget: 1,
	}, redrive.Handler{Apply: apply, Match: match}); !errors.Is(err, redrive.ErrDenied) {
		t.Fatalf("redrive of conflict quarantine returned %v, want ErrDenied", err)
	}

	for i, tc := range []struct {
		name string
		out  payworker.Outcome
	}{
		{"closed_r1", payworker.Outcome{
			TenantID: e.tenant.String(), PaymentID: p1, ReservationID: r1.ID.String(), OrderID: orderID.String(),
			Status: provider.StatusSucceeded, ProviderName: "simpay", ProviderChargeID: "chg_missing_closed_r1",
			EvidenceSource: payworker.EvidenceProviderInquiry, DecidedAt: time.Now().UTC(),
		}},
		{"wrong_order_r2", payworker.Outcome{
			TenantID: e.tenant.String(), PaymentID: uuid.NewV7().String(), ReservationID: r2.ID.String(),
			OrderID: uuid.NewV7().String(), Status: provider.StatusDeclined,
			ProviderName: "simpay", ProviderChargeID: "chg_missing_wrong_order", DeclineCode: "card_declined",
			EvidenceSource: payworker.EvidenceProviderInquiry, DecidedAt: time.Now().UTC(),
		}},
	} {
		evID := uuid.NewV7()
		tc.out.EventID = evID.String()
		msg, err := outcome.Encode(tc.out)
		if err != nil {
			t.Fatal(err)
		}
		if err := inbox.Transact(ctx, e.invWorkerPool, func(tx pgx.Tx) error {
			return inbox.CaptureTx(ctx, tx, inbox.Delivery{
				LogicalConsumer: subscriber.LogicalConsumer, Stream: subscriber.Stream,
				Generation: "g1-match", Sequence: uint64(i + 1), Message: msg,
			}, inbox.Missing)
		}); err != nil {
			t.Fatal(err)
		}
		var caseID string
		if err := e.invAdmin.QueryRow(ctx, "SELECT quarantine_id::text FROM app.inbox_quarantine WHERE event_id = $1", evID).Scan(&caseID); err != nil {
			t.Fatal(err)
		}
		if _, err := redrive.Run(ctx, e.invWorkerPool, redrive.Approval{
			ID: uuid.NewV7().String(), Actor: "ops-inv", Consumer: subscriber.LogicalConsumer,
			CaseID: caseID, Action: redrive.ActionRedrive, Reason: "test match refuses " + tc.name, Budget: 1,
		}, redrive.Handler{Apply: apply, Match: match}); !errors.Is(err, redrive.ErrDenied) {
			t.Fatalf("redrive of missing case %s returned %v, want ErrDenied", tc.name, err)
		}
		var startedCount int
		if err := e.invAdmin.QueryRow(ctx, "SELECT count(*) FROM app.inbox_recovery WHERE quarantine_id = $1 AND action = 'redrive' AND result <> 'refused'", caseID).Scan(&startedCount); err != nil {
			t.Fatal(err)
		}
		if startedCount != 0 {
			t.Fatalf("match-refused redrive %s consumed budget: started=%d", tc.name, startedCount)
		}
	}
	e.assertNoDecision(t, ctx, e.tenant, r2.ID)
	e.assertStock(t, ctx, e.tenant, sku, 1, 0)

	wrongPrincipalMatch, err := subscriber.NewMatch(uuid.NewV7())
	if err != nil {
		t.Fatal(err)
	}
	if err := inbox.Transact(ctx, e.invWorkerPool, func(tx pgx.Tx) error {
		matched, err := match(ctx, tx, origDelivery)
		if err != nil || !matched {
			t.Fatalf("NewMatch on applied R1 got matched=%v err=%v, want true nil", matched, err)
		}
		if _, err := wrongPrincipalMatch(ctx, tx, origDelivery); !errors.Is(err, inbox.ErrConflict) {
			t.Fatalf("NewMatch with mismatched principal got %v, want ErrConflict", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	p2 := uuid.NewV7().String()
	e.startPayment(t, ctx, e.buyer, r2, p2, 1900, "tok_synth_ok", time.Now().UTC().Add(5*time.Minute))
	beforeR2Delivered := e.consumerDelivered(t, ctx)
	w2 := startSagaProc(t, e.payWorkerBin, "-f", e.paymentsWorkerConfig(t, e.sim.Config()))
	relay2 := startSagaProc(t, e.payRelayBin, "-f", e.paymentsRelayConfig(t))
	sub2 := startSagaProc(t, e.invSubBin, "-f", e.inventorySubscriberConfig(t))
	e.waitCond(t, e.invAdmin, "SELECT EXISTS (SELECT FROM app.stock_reservation_decision WHERE tenant_id = $1 AND reservation_id = $2)", e.tenant, r2.ID)
	e.waitConsumerIdle(t, ctx, beforeR2Delivered+1)
	stopSagaProc(t, w2)
	stopSagaProc(t, relay2)
	stopSagaProc(t, sub2)

	eventID2 := e.paymentOutcomeEventID(t, ctx, p2)
	e.assertSimulatorExact(t, ctx, r2.ID, 1, 0, 1)
	e.assertDecision(t, ctx, e.tenant, r2.ID, stock.OutcomeConfirmed, stock.ReasonPaymentSettled, eventID2, "payment:"+p2+":"+eventID2.String())
	e.assertDecision(t, ctx, e.tenant, r1.ID, stock.OutcomeReleased, stock.ReasonPaymentDeclined, eventID1, "payment:"+p1+":"+eventID1.String())
	e.assertStock(t, ctx, e.tenant, sku, 1, 0)
}

func (e *sagaEnv) testDeliveryCommitsDuringMatch(t *testing.T) {
	apply, err := subscriber.NewApply(e.sagaPrincipal, subscriber.AuthorizePrincipal(e.sagaPrincipal))
	if err != nil {
		t.Fatal(err)
	}
	for i, tc := range []struct {
		name      string
		principal uuid.UUID
		wantErr   error
	}{
		{"matching_decision", e.sagaPrincipal, nil},
		{"wrong_principal", uuid.NewV7(), inbox.ErrConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			match, err := subscriber.NewMatch(tc.principal)
			if err != nil {
				t.Fatal(err)
			}
			sku := "SAGA-MATCH-" + tc.name
			r := e.reserveSKU(t, ctx, e.buyer, sku)
			eventID := uuid.NewV7()
			paymentID := uuid.NewV7().String()
			msg, err := outcome.Encode(payworker.Outcome{
				EventID: eventID.String(), TenantID: e.tenant.String(), PaymentID: paymentID,
				ReservationID: r.ID.String(), OrderID: r.OrderID.String(), Status: provider.StatusDeclined,
				DeclineCode: "expired_before_dispatch", EvidenceSource: payworker.EvidencePreSendRejected,
				DecidedAt: time.Now().UTC(),
			})
			if err != nil {
				t.Fatal(err)
			}
			d := inbox.Delivery{
				LogicalConsumer: subscriber.LogicalConsumer, Stream: subscriber.Stream,
				Generation: "g1-concurrent", Sequence: uint64(i + 1), Message: msg,
			}
			err = inbox.Transact(ctx, e.invWorkerPool, func(tx pgx.Tx) error {
				reader := &deliveryBetweenReads{Tx: tx, deliver: func() {
					if err := inbox.Process(ctx, e.invWorkerPool, d, apply); err != nil {
						t.Fatalf("concurrent delivery: %v", err)
					}
				}}
				matched, err := match(ctx, reader, d)
				if !errors.Is(err, tc.wantErr) || matched != (tc.wantErr == nil) {
					t.Fatalf("matched=%v err=%v, want matched=%v err=%v", matched, err, tc.wantErr == nil, tc.wantErr)
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			e.assertInboxRow(t, ctx, eventID, r.ID)
			e.assertDecision(t, ctx, e.tenant, r.ID, stock.OutcomeReleased, stock.ReasonCancelledBeforePayment, eventID, "payment:"+paymentID+":"+eventID.String())
			e.assertStock(t, ctx, e.tenant, sku, 1, 1)
		})
	}
}

func (e *sagaEnv) testInboxRejectsPaddedRegistration(t *testing.T) {
	ctx := t.Context()
	for _, cfg := range []string{
		e.reconcileConfig(t, subscriber.LogicalConsumer+" ", "g-invalid"),
		e.reconcileConfig(t, subscriber.LogicalConsumer, "g-invalid "),
	} {
		out, err := exec.CommandContext(ctx, e.invReconcileBin, "-f", cfg, "-init", "-start", "1", "-window", "0s").CombinedOutput()
		if err == nil || !strings.Contains(string(out), "verify subscription") {
			t.Errorf("registration got err=%v out=%q", err, out)
		}
	}
	var count int
	if err := e.invAdmin.QueryRow(ctx, "SELECT count(*) FROM app.inbox_subscription WHERE stream_generation IN ('g-invalid','g-invalid ')").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("invalid registrations wrote %d subscriptions", count)
	}
}

func (e *sagaEnv) testInboxReconcileAndRedriveMissedRelease(t *testing.T) {
	ctx := t.Context()
	const sku = "SAGA-REDRIVE-1"
	r1, p1, eventID, seq := e.publishMissedRelease(t, ctx, sku)
	recCfgPath := e.reconcileConfig(t, subscriber.LogicalConsumer, "g1")
	caseID := e.captureMissedRelease(t, ctx, recCfgPath, subscriber.LogicalConsumer, "g1", eventID, seq, "-init", "-start", "1")
	e.assertNoDecision(t, ctx, e.tenant, r1.ID)
	e.assertStock(t, ctx, e.tenant, sku, 1, 0)
	assertSignal(t, e.invRO, `SELECT q.quarantine_id::text = $4 AND q.failure_code = 'missing' AND q.resolution_state = $5
		AND NOT (to_jsonb(q) ?| ARRAY['original_headers', 'original_payload', 'actor', 'reason'])
		AND s.through_sequence >= q.stream_sequence AND s.pending_count = 0
		FROM diagnostics.inbox_quarantine q
		JOIN diagnostics.inbox_subscription s USING (logical_consumer, stream_generation, stream)
		WHERE q.logical_consumer = $1 AND q.stream = 'PAYMENTS' AND q.stream_generation = 'g1'
		  AND q.event_id = $2 AND q.stream_sequence = $3`,
		subscriber.LogicalConsumer, eventID, seq, caseID, string(redrive.StateInvestigating))

	e.redriveRelease(t, ctx, subscriber.LogicalConsumer, caseID)
	e.assertInboxRow(t, ctx, eventID, r1.ID)
	e.assertDecision(t, ctx, e.tenant, r1.ID, stock.OutcomeReleased, stock.ReasonCancelledBeforePayment, eventID, "payment:"+p1+":"+eventID.String())
	e.assertStock(t, ctx, e.tenant, sku, 1, 1)
	assertSignal(t, e.invRO, `SELECT r.decision_event_id = $4 AND r.decision_outcome = 'released'
		AND r.decision_reason = 'cancelled_before_payment' AND r.sku_available = 1 AND r.held_for IS NULL
		AND i.stream = 'PAYMENTS' AND i.stream_generation = 'g1' AND i.stream_sequence = $5
		FROM diagnostics.inventory_saga r JOIN diagnostics.inbox_receipts i
		  ON i.event_id = r.decision_event_id AND i.logical_consumer = 'inventory.payment_outcome'
		WHERE r.tenant_id = $1 AND r.reservation_id = $2 AND r.order_id = $3`,
		e.tenant, r1.ID, r1.OrderID, eventID, seq)
	assertSignal(t, e.invRO, `SELECT NOT EXISTS (SELECT FROM diagnostics.inbox_quarantine WHERE logical_consumer = $1 AND event_id = $2)
		AND NOT EXISTS (SELECT FROM diagnostics.inbox_reconcile_gaps WHERE logical_consumer = $1 AND stream_generation = 'g1')`,
		subscriber.LogicalConsumer, eventID)

	recAgainOut, err := exec.CommandContext(ctx, e.invReconcileBin, "-f", recCfgPath, "-window", "0s").CombinedOutput()
	if err != nil {
		t.Fatalf("second inventory-inbox-reconcile failed: %v\n%s", err, recAgainOut)
	}
	var recAgainRep reconcile.Report
	if err := json.Unmarshal(recAgainOut, &recAgainRep); err != nil {
		t.Fatalf("parse second reconcile report: %v\n%s", err, recAgainOut)
	}
	if recAgainRep.Captured != 0 || recAgainRep.OpenRanges != 0 {
		t.Fatalf("expected second reconcile to be clean, report=%+v", recAgainRep)
	}

	beforeRedriveDelivered := e.consumerDelivered(t, ctx)
	sub := startSagaProc(t, e.invSubBin, "-f", e.inventorySubscriberConfig(t))
	e.waitConsumerIdle(t, ctx, beforeRedriveDelivered+1)
	stopSagaProc(t, sub)
	e.assertStock(t, ctx, e.tenant, sku, 1, 1)
}

func (e *sagaEnv) testInboxReconcileAndRedriveHistoricalConsumer(t *testing.T) {
	ctx := t.Context()
	const (
		consumer   = "inventory.payment_outcome "
		generation = "g-old "
		sku        = "SAGA-REDRIVE-HISTORICAL"
	)
	r, _, eventID, seq := e.publishMissedRelease(t, ctx, sku)
	client, err := jetstream.Open(ctx, e.brk.Config(broker.Recovery))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Conn.Close()
	stream, err := client.JS.Stream(ctx, subscriber.Stream)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.invAdmin.Exec(ctx, `INSERT INTO app.inbox_subscription
		(logical_consumer,stream_generation,stream,source_created_ns,durable,subject_filter,start_sequence)
		VALUES ($1,$2,$3,$4,$5,$6,$7)`, consumer, generation, subscriber.Stream, stream.CachedInfo().Created.UnixNano(),
		subscriber.DefaultDurable, subscriber.PaymentOutcome.Subject, seq); err != nil {
		t.Fatal(err)
	}
	cfg := e.reconcileConfig(t, consumer, generation)
	caseID := e.captureMissedRelease(t, ctx, cfg, consumer, generation, eventID, seq)
	if out, err := e.runRedrive(t, ctx, subscriber.LogicalConsumer, caseID); err == nil || strings.TrimSpace(string(out)) != redrive.ErrDenied.Error() {
		t.Fatalf("redrive with trimmed consumer got err=%v out=%q", err, out)
	}
	e.assertNoDecision(t, ctx, e.tenant, r.ID)
	e.assertStock(t, ctx, e.tenant, sku, 1, 0)

	e.redriveRelease(t, ctx, consumer, caseID)
	e.assertStock(t, ctx, e.tenant, sku, 1, 1)
	if out, err := e.runRedrive(t, ctx, consumer, caseID); err == nil || strings.TrimSpace(string(out)) != redrive.ErrDenied.Error() {
		t.Fatalf("second redrive got err=%v out=%q", err, out)
	}
	var applied bool
	if err := e.invAdmin.QueryRow(ctx, `SELECT count(*) = 1 AND bool_and(
		i.logical_consumer = $1 AND i.stream_generation = $2 AND i.stream_sequence = $3
		AND d.outcome = 'released' AND d.principal_id = '119091d4-52e3-8059-ad14-1681a15634e4')
		FROM app.inbox i JOIN app.stock_reservation_decision d ON d.request_key = i.event_id
		WHERE i.event_id = $4 AND d.tenant_id = $5 AND d.reservation_id = $6`,
		consumer, generation, seq, eventID, e.tenant, r.ID).Scan(&applied); err != nil || !applied {
		t.Fatalf("historical consumer receipt and release mismatch: applied=%v err=%v", applied, err)
	}
	e.assertStock(t, ctx, e.tenant, sku, 1, 1)
}

func (e *sagaEnv) testSubscriberStartupConnectionCleanup(t *testing.T) {
	t.Helper()
	invSub := runner.Subscriber{
		Owner:       "inventory",
		ServiceName: "inventory-subscriber",
		Stream:      subscriber.Stream,
		Subject:     subscriber.PaymentOutcome.Subject,
		CheckAccess: subscriber.CheckStockAccess,
		Apply:       subscriber.NewConsumerApply,
	}
	baseConfig := func() runner.Config {
		return runner.Config{
			Postgres:        e.cluster.Config("inventory_worker"),
			JetStream:       e.brk.Config(broker.Subscriber),
			LogicalConsumer: subscriber.LogicalConsumer,
			Durable:         subscriber.DefaultDurable,
			Generation:      "g1",
		}
	}
	natsConnections := func(t *testing.T, ctx context.Context) (int, int64) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, e.brk.MonitorURL+"/varz", http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := (&http.Client{Timeout: time.Second}).Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		var stats struct {
			Active int   `json:"connections"`
			Total  int64 `json:"total_connections"`
		}
		if err := json.UnmarshalRead(resp.Body, &stats); err != nil {
			t.Fatal(err)
		}
		return stats.Active, stats.Total
	}
	waitNATSIdle := func(t *testing.T, ctx context.Context) int64 {
		t.Helper()
		waitCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		pending := errors.New("nats connections still open")
		var lastOpen int
		total, err := backoff.Retry(waitCtx, func() (int64, error) {
			open, total := natsConnections(t, waitCtx)
			lastOpen = open
			if open == 0 {
				return total, nil
			}
			return 0, pending
		}, backoff.WithBackOff(backoff.NewConstantBackOff(20*time.Millisecond)), backoff.WithMaxElapsedTime(0))
		if err != nil {
			t.Fatalf("NATS did not settle to 0 open connections before test: %d open (%v)", lastOpen, err)
		}
		return total
	}
	pgObserver := func(t *testing.T, ctx context.Context) (func(context.Context) (int, int64), int64) {
		t.Helper()
		var existingPIDs []int32
		if err := e.invAdmin.QueryRow(ctx, `SELECT COALESCE(array_agg(pid), ARRAY[]::int[])
			FROM pg_stat_activity WHERE datname = 'inventory' AND usename = 'inventory_worker'`).Scan(&existingPIDs); err != nil {
			t.Fatal(err)
		}
		read := func(readCtx context.Context) (int, int64) {
			var active int
			var total int64
			err := e.invAdmin.QueryRow(readCtx, `SELECT
				(SELECT count(*) FROM pg_stat_activity WHERE datname = 'inventory' AND usename = 'inventory_worker' AND NOT (pid = ANY($1))),
				sessions FROM pg_stat_database WHERE datname = 'inventory'`, existingPIDs).Scan(&active, &total)
			if err != nil {
				t.Fatal(err)
			}
			return active, total
		}
		_, before := read(ctx)
		return read, before
	}

	t.Run("subscriber_startup_access_failure_closes_connections", func(t *testing.T) {
		subCtx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		if _, err := e.invAdmin.Exec(subCtx, "REVOKE UPDATE (available) ON app.stock_item FROM inventory_worker"); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			cleanCtx, stop := cleanupContext(t)
			defer stop()
			_, _ = e.invAdmin.Exec(cleanCtx, "GRANT UPDATE (available) ON app.stock_item TO inventory_worker")
		})
		pgSessions, pgBefore := pgObserver(t, subCtx)
		natsBefore := waitNATSIdle(t, subCtx)

		if err := invSub.Run(subCtx, baseConfig()); !errors.Is(err, subscriber.ErrAccess) {
			t.Fatalf("run with revoked stock update grant: got %v, want ErrAccess", err)
		}
		waitCtx, cancelWait := context.WithTimeout(subCtx, 3*time.Second)
		defer cancelWait()
		pending := errors.New("connections still open")
		var pgOpen, natsOpen int
		var pgTotal, natsTotal int64
		if _, err := backoff.Retry(waitCtx, func() (struct{}, error) {
			pgOpen, pgTotal = pgSessions(waitCtx)
			natsOpen, natsTotal = natsConnections(t, waitCtx)
			if pgOpen == 0 && natsOpen == 0 && pgTotal > pgBefore && natsTotal == natsBefore {
				return struct{}{}, nil
			}
			return struct{}{}, pending
		}, backoff.WithBackOff(backoff.NewConstantBackOff(20*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
			t.Fatalf("after revoked grant run: PostgreSQL %d open, %d new sessions, NATS %d open, %d new connections (want 0): %v",
				pgOpen, pgTotal-pgBefore, natsOpen, natsTotal-natsBefore, err)
		}
	})

	t.Run("subscriber_startup_bind_failure_closes_both_connections", func(t *testing.T) {
		subCtx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		pgSessions, pgBefore := pgObserver(t, subCtx)
		natsBefore := waitNATSIdle(t, subCtx)
		cfg := baseConfig()
		cfg.Durable = "DOES_NOT_EXIST"

		if err := invSub.Run(subCtx, cfg); !errors.Is(err, jetstream.ErrUnavailable) {
			t.Fatalf("run with missing durable: got %v, want jetstream.ErrUnavailable", err)
		}
		waitCtx, cancelWait := context.WithTimeout(subCtx, 3*time.Second)
		defer cancelWait()
		pending := errors.New("connections still open")
		var pgOpen, natsOpen int
		var pgTotal, natsTotal int64
		if _, err := backoff.Retry(waitCtx, func() (struct{}, error) {
			pgOpen, pgTotal = pgSessions(waitCtx)
			natsOpen, natsTotal = natsConnections(t, waitCtx)
			if pgOpen == 0 && natsOpen == 0 && pgTotal > pgBefore && natsTotal > natsBefore {
				return struct{}{}, nil
			}
			return struct{}{}, pending
		}, backoff.WithBackOff(backoff.NewConstantBackOff(20*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
			t.Fatalf("after bind failure run: PostgreSQL %d open, %d new sessions, NATS %d open, %d new connections: %v",
				pgOpen, pgTotal-pgBefore, natsOpen, natsTotal-natsBefore, err)
		}
	})
}
