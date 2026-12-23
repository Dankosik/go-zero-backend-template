//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"
	"github.com/riverqueue/river"

	"example.com/backend/examples/inventory/events/subscriber"
	"example.com/backend/examples/inventory/internal/stock"
	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/events/outcome"
	"example.com/backend/examples/payments/httpprovider"
	"example.com/backend/examples/payments/provider"
	payrecover "example.com/backend/examples/payments/recover"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/inbox/reconcile"
	"example.com/backend/internal/platform/inbox/redrive"
	"example.com/backend/internal/platform/jetstream"
	jobenqueue "example.com/backend/internal/platform/jobs/enqueue"
	jobsmigrate "example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/paymenttest"
	"example.com/backend/tests/fixtures/pgtest"
)

type syncLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *syncLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *syncLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

type managedProc struct {
	cmd  *exec.Cmd
	logs *syncLog
	done chan error
}

func startProc(t *testing.T, bin string, args ...string) *managedProc {
	t.Helper()
	logs := &syncLog{}
	cmd := exec.CommandContext(t.Context(), bin, args...)
	cmd.Stdout = logs
	cmd.Stderr = logs
	if err := cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", bin, err)
	}
	p := &managedProc{cmd: cmd, logs: logs, done: make(chan error, 1)}
	go func() { p.done <- cmd.Wait() }()
	t.Cleanup(func() { p.stop(t, false) })
	return p
}

func (p *managedProc) stop(t *testing.T, kill bool) {
	t.Helper()
	if p == nil || p.cmd == nil || p.cmd.Process == nil {
		return
	}
	proc := p.cmd.Process
	p.cmd = nil
	sig := os.Signal(syscall.SIGTERM)
	if kill {
		sig = syscall.SIGKILL
	}
	_ = proc.Signal(sig)
	select {
	case err := <-p.done:
		if !kill && err != nil {
			t.Fatalf("process exit error: %v\n%s", err, p.logs.String())
		}
	case <-time.After(10 * time.Second):
		_ = proc.Kill()
		err := <-p.done
		t.Fatalf("process did not stop in time (%v)\n%s", err, p.logs.String())
	}
}

type sagaEnv struct {
	cluster *pgtest.Cluster
	sim     *paymenttest.Server
	brk     *broker.Server

	invAdmin *pgx.Conn
	payAdmin *pgx.Conn

	invAppPool    *pgxpool.Pool
	invWorkerPool *pgxpool.Pool
	payAppPool    *pgxpool.Pool
	payWorkerPool *pgxpool.Pool

	invStore  stock.Store
	payInsert interface {
		Start(ctx context.Context, spec payenqueue.Spec) (string, error)
	}

	payWorkerBin    string
	payRelayBin     string
	payRecoverBin   string
	invSubBin       string
	invRedriveBin   string
	invReconcileBin string

	sagaPrincipal uuid.UUID
}

type txPayStarter struct {
	pool *pgxpool.Pool
}

func (s txPayStarter) Start(ctx context.Context, spec payenqueue.Spec) (string, error) {
	ins, err := jobenqueue.NewInserter()
	if err != nil {
		return "", err
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return "", err
	}
	defer func() { _ = postgres.Rollback(ctx, tx) }()
	id, err := payenqueue.StartTx(ctx, tx, ins, spec)
	if err != nil {
		return "", err
	}
	if err := postgres.Commit(ctx, tx); err != nil {
		return "", err
	}
	return id, nil
}

func newSagaEnv(t *testing.T, ctx context.Context) *sagaEnv {
	t.Helper()
	cluster := pgtest.Start(t)
	cluster.Prepare(t, "inventory", "app,worker")
	cluster.Prepare(t, "payments", "app,worker")
	cluster.Prepare(t, "provider", "app")

	if _, err := migrate.Run(ctx, migrate.Options{
		Owner: "inventory", Roles: []string{"app", "worker"},
		Dir: "../migrations", VerifyFile: "../verify.sql", Extension: "../events",
		Config: cluster.Config("inventory_migrator"),
	}); err != nil {
		t.Fatalf("migrate inventory events: %v", err)
	}
	if _, err := migrate.Run(ctx, migrate.Options{
		Owner: "payments", Roles: []string{"app", "worker"}, River: jobsmigrate.River{},
		Dir: "../../payments/migrations", VerifyFile: "../../payments/verify.sql", Extension: "../../payments/events",
		Config: cluster.Config("payments_migrator"),
	}); err != nil {
		t.Fatalf("migrate payments events: %v", err)
	}

	invAdmin, err := pgx.Connect(ctx, cluster.AdminDSN("inventory"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = invAdmin.Close(context.Background()) })
	payAdmin, err := pgx.Connect(ctx, cluster.AdminDSN("payments"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = payAdmin.Close(context.Background()) })
	provAdmin, err := pgx.Connect(ctx, cluster.AdminDSN("provider"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = provAdmin.Close(context.Background()) })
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

	return &sagaEnv{
		cluster:         cluster,
		sim:             sim,
		brk:             brk,
		invAdmin:        invAdmin,
		payAdmin:        payAdmin,
		invAppPool:      invAppPool,
		invWorkerPool:   invWorkerPool,
		payAppPool:      payAppPool,
		payWorkerPool:   payWorkerPool,
		invStore:        invStore,
		payInsert:       txPayStarter{pool: payAppPool},
		payWorkerBin:    bins[0].out,
		payRelayBin:     bins[1].out,
		payRecoverBin:   bins[2].out,
		invSubBin:       bins[3].out,
		invRedriveBin:   bins[4].out,
		invReconcileBin: bins[5].out,
		sagaPrincipal:   subscriber.ServicePrincipal(subscriber.LogicalConsumer),
	}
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

func (*sagaEnv) waitCond(t *testing.T, ctx context.Context, conn *pgx.Conn, query string, args ...any) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		var ok bool
		if err := conn.QueryRow(ctx, query, args...).Scan(&ok); err != nil {
			t.Fatal(err)
		}
		if ok {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("condition timed out: %s", query)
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
	deadline := time.Now().Add(15 * time.Second)
	var last *js.ConsumerInfo
	for time.Now().Before(deadline) {
		info, err := obsCons.Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		last = info
		if info.NumAckPending == 0 && info.NumPending == 0 && info.Delivered.Consumer >= minDelivered {
			return *info
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("consumer did not become idle (want delivered >= %d): %+v", minDelivered, last)
	return js.ConsumerInfo{}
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
	ctx, cancel := context.WithTimeout(t.Context(), 180*time.Second)
	defer cancel()

	e := newSagaEnv(t, ctx)
	tenant := uuid.Must(uuid.NewV7())
	buyer := stock.Actor{TenantID: tenant, PrincipalID: uuid.Must(uuid.NewV7())}

	t.Run("reservation_request_identity_is_private", func(t *testing.T) {
		for _, query := range []string{
			"SELECT principal_id FROM app.stock_reservation LIMIT 0",
			"SELECT request_key FROM app.stock_reservation LIMIT 0",
		} {
			_, err := e.invWorkerPool.Exec(ctx, query)
			if pgErr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgErr.Code != pgerrcode.InsufficientPrivilege {
				t.Errorf("inventory_worker %q got %v, want insufficient privilege", query, err)
			}
		}
	})

	t.Run("success_with_lost_charge_reply", func(t *testing.T) {
		sku := "SAGA-SUCCESS-LOST-1"
		e.seedStock(t, ctx, tenant, sku, 1)
		orderID := uuid.Must(uuid.NewV7())
		r1, _, err := e.invStore.Reserve(ctx, buyer, stock.ReserveRequest{
			OrderID: orderID, SKU: sku, Quantity: 1, Key: uuid.Must(uuid.NewV7()),
		})
		if err != nil {
			t.Fatal(err)
		}
		e.assertStock(t, ctx, tenant, sku, 1, 0)

		const token = "tok_synth_secret_s1"
		p1 := uuid.Must(uuid.NewV7()).String()
		committed := make(chan struct{})
		e.sim.QueueCharge(p1, paymenttest.ChargeAction{DropAfterCommit: true, Committed: committed})

		if _, err := e.payInsert.Start(ctx, payenqueue.Spec{
			PaymentID:     p1,
			TenantID:      tenant.String(),
			PrincipalID:   buyer.PrincipalID.String(),
			ReservationID: r1.ID.String(),
			OrderID:       orderID.String(),
			AmountMinor:   2500,
			Currency:      "USD",
			PaymentToken:  token,
			PayBy:         time.Now().UTC().Add(5 * time.Minute),
		}); err != nil {
			t.Fatal(err)
		}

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
		w1 := startProc(t, e.payWorkerBin, "-f", workerCfg)
		select {
		case <-committed:
		case <-time.After(10 * time.Second):
			t.Fatal("simulator charge did not commit")
		}
		e.waitCond(t, ctx, e.payAdmin, "SELECT status = 'uncertain' FROM app.payments WHERE payment_id = $1", p1)
		w1.stop(t, false)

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
		e.assertNoDecision(t, ctx, tenant, r1.ID)
		e.assertStock(t, ctx, tenant, sku, 1, 0)

		w2 := startProc(t, e.payWorkerBin, "-f", workerCfg)
		relay := startProc(t, e.payRelayBin, "-f", e.paymentsRelayConfig(t))
		sub := startProc(t, e.invSubBin, "-f", e.inventorySubscriberConfig(t))

		e.waitCond(t, ctx, e.invAdmin, "SELECT EXISTS (SELECT FROM app.stock_reservation_decision WHERE tenant_id = $1 AND reservation_id = $2)", tenant, r1.ID)
		e.waitConsumerIdle(t, ctx, beforeDelivered+1)
		w2.stop(t, false)
		relay.stop(t, false)
		sub.stop(t, false)

		eventID := e.paymentOutcomeEventID(t, ctx, p1)
		e.assertSimulatorExact(t, ctx, r1.ID, 1, 1, 1)
		e.assertPaymentRows(t, ctx, p1, "succeeded", 1, 1)
		e.assertDecision(t, ctx, tenant, r1.ID, stock.OutcomeConfirmed, stock.ReasonPaymentSettled, eventID, "payment:"+p1+":"+eventID.String())
		e.assertStock(t, ctx, tenant, sku, 1, 0)
		seq := e.assertInboxRow(t, ctx, eventID, r1.ID)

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
		if factProvider != providerCfg.ProviderName {
			t.Fatalf("payment fact provider = %q, want %q", factProvider, providerCfg.ProviderName)
		}
		if !tokenCleared || factOutcome != "succeeded" || factEvidence != payworker.EvidenceProviderInquiry || jobContainsTok {
			t.Fatalf("unexpected payment artifact state: tokenCleared=%v fact=(%s,%s) jobLeak=%v", tokenCleared, factOutcome, factEvidence, jobContainsTok)
		}
		recClient, err := jetstream.Open(ctx, e.brk.Config(broker.Recovery))
		if err != nil {
			t.Fatal(err)
		}
		payStream, err := recClient.JS.Stream(ctx, subscriber.Stream)
		if err != nil {
			t.Fatal(err)
		}
		rawStreamMsg, err := payStream.GetMsg(ctx, seq)
		recClient.Conn.Close()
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
		lateDeclineID := uuid.Must(uuid.NewV7())
		lateDeclineMsg, err := outcome.Encode(payworker.Outcome{
			EventID:          lateDeclineID.String(),
			TenantID:         tenant.String(),
			PaymentID:        p1,
			ReservationID:    r1.ID.String(),
			OrderID:          orderID.String(),
			Status:           provider.StatusDeclined,
			ProviderName:     "simpay",
			ProviderChargeID: "chg_late_decline_confirmed",
			DeclineCode:      "reversed",
			EvidenceSource:   payworker.EvidenceProviderInquiry,
			DecidedAt:        time.Now().UTC(),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := inbox.Process(ctx, e.invWorkerPool, inbox.Delivery{
			LogicalConsumer: subscriber.LogicalConsumer,
			Stream:          subscriber.Stream,
			Generation:      "g1-direct",
			Sequence:        1,
			Message:         lateDeclineMsg,
		}, applyConfirmed); !errors.Is(err, inbox.ErrQuarantined) {
			t.Fatalf("late decline on confirmed reservation = %v, want ErrQuarantined", err)
		}

		wrongOrderID := uuid.Must(uuid.NewV7())
		wrongOrderMsg, err := outcome.Encode(payworker.Outcome{
			EventID:          wrongOrderID.String(),
			TenantID:         tenant.String(),
			PaymentID:        p1,
			ReservationID:    r1.ID.String(),
			OrderID:          uuid.Must(uuid.NewV7()).String(),
			Status:           provider.StatusSucceeded,
			ProviderName:     "simpay",
			ProviderChargeID: "chg_wrong_order",
			EvidenceSource:   payworker.EvidenceProviderInquiry,
			DecidedAt:        time.Now().UTC(),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := inbox.Process(ctx, e.invWorkerPool, inbox.Delivery{
			LogicalConsumer: subscriber.LogicalConsumer,
			Stream:          subscriber.Stream,
			Generation:      "g1-direct",
			Sequence:        2,
			Message:         wrongOrderMsg,
		}, applyConfirmed); !errors.Is(err, inbox.ErrQuarantined) {
			t.Fatalf("wrong order_id outcome = %v, want ErrQuarantined", err)
		}

		unknownResID := uuid.Must(uuid.NewV7())
		unknownResMsg, err := outcome.Encode(payworker.Outcome{
			EventID:          unknownResID.String(),
			TenantID:         tenant.String(),
			PaymentID:        p1,
			ReservationID:    uuid.Must(uuid.NewV7()).String(),
			OrderID:          orderID.String(),
			Status:           provider.StatusDeclined,
			ProviderName:     "simpay",
			ProviderChargeID: "chg_unknown_res",
			DeclineCode:      "card_declined",
			EvidenceSource:   payworker.EvidenceProviderInquiry,
			DecidedAt:        time.Now().UTC(),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := inbox.Process(ctx, e.invWorkerPool, inbox.Delivery{
			LogicalConsumer: subscriber.LogicalConsumer,
			Stream:          subscriber.Stream,
			Generation:      "g1-direct",
			Sequence:        3,
			Message:         unknownResMsg,
		}, applyConfirmed); !errors.Is(err, inbox.ErrQuarantined) {
			t.Fatalf("unknown reservation outcome = %v, want ErrQuarantined", err)
		}

		var confirmedConflicts int
		if err := e.invAdmin.QueryRow(ctx, `SELECT count(*) FROM app.inbox_quarantine
			WHERE event_id IN ($1, $2, $3) AND failure_code = 'conflict'`,
			lateDeclineID, wrongOrderID, unknownResID).Scan(&confirmedConflicts); err != nil {
			t.Fatal(err)
		}
		if confirmedConflicts != 3 {
			t.Fatalf("expected 3 conflict quarantine rows for confirmed/mismatched/unknown outcomes, got %d", confirmedConflicts)
		}
		e.assertDecision(t, ctx, tenant, r1.ID, stock.OutcomeConfirmed, stock.ReasonPaymentSettled, eventID, "payment:"+p1+":"+eventID.String())
		e.assertStock(t, ctx, tenant, sku, 1, 0)
	})

	t.Run("decline_and_stop_before_release_resumed_by_new_process", func(t *testing.T) {
		sku := "SAGA-DECLINE-CRASH-1"
		e.seedStock(t, ctx, tenant, sku, 1)
		orderID := uuid.Must(uuid.NewV7())
		r1, _, err := e.invStore.Reserve(ctx, buyer, stock.ReserveRequest{
			OrderID: orderID, SKU: sku, Quantity: 1, Key: uuid.Must(uuid.NewV7()),
		})
		if err != nil {
			t.Fatal(err)
		}

		p1 := uuid.Must(uuid.NewV7()).String()
		e.sim.QueueCharge(p1, paymenttest.ChargeAction{DeclineCode: "insufficient_funds"})
		if _, err := e.payInsert.Start(ctx, payenqueue.Spec{
			PaymentID:     p1,
			TenantID:      tenant.String(),
			PrincipalID:   buyer.PrincipalID.String(),
			ReservationID: r1.ID.String(),
			OrderID:       orderID.String(),
			AmountMinor:   1500,
			Currency:      "USD",
			PaymentToken:  "tok_synth_ok",
			PayBy:         time.Now().UTC().Add(5 * time.Minute),
		}); err != nil {
			t.Fatal(err)
		}

		w1 := startProc(t, e.payWorkerBin, "-f", e.paymentsWorkerConfig(t, e.sim.Config()))
		e.waitCond(t, ctx, e.payAdmin, "SELECT status = 'declined' FROM app.payments WHERE payment_id = $1", p1)
		w1.stop(t, true)

		eventID := e.paymentOutcomeEventID(t, ctx, p1)
		e.assertSimulatorExact(t, ctx, r1.ID, 1, 0, 0)
		e.assertPaymentRows(t, ctx, p1, "declined", 1, 1)
		e.assertNoDecision(t, ctx, tenant, r1.ID)
		e.assertStock(t, ctx, tenant, sku, 1, 0)

		beforeDelivered := e.consumerDelivered(t, ctx)
		relay := startProc(t, e.payRelayBin, "-f", e.paymentsRelayConfig(t))
		sub := startProc(t, e.invSubBin, "-f", e.inventorySubscriberConfig(t))
		e.waitCond(t, ctx, e.invAdmin, "SELECT EXISTS (SELECT FROM app.stock_reservation_decision WHERE tenant_id = $1 AND reservation_id = $2)", tenant, r1.ID)
		e.waitCond(t, ctx, e.payAdmin, `SELECT EXISTS (
			SELECT FROM app.river_job j
			JOIN app.payments p ON p.outcome_event_id::text = j.args->>'event_id'
			WHERE p.payment_id = $1 AND j.queue = 'publish' AND j.state = 'completed'
		)`, p1)
		e.waitConsumerIdle(t, ctx, beforeDelivered+1)
		relay.stop(t, false)
		sub.stop(t, false)

		e.assertSimulatorExact(t, ctx, r1.ID, 1, 0, 0)
		e.assertInboxRow(t, ctx, eventID, r1.ID)
		e.assertDecision(t, ctx, tenant, r1.ID, stock.OutcomeReleased, stock.ReasonPaymentDeclined, eventID, "payment:"+p1+":"+eventID.String())
		e.assertStock(t, ctx, tenant, sku, 1, 1)
	})

	t.Run("stop_after_release_commit_before_ack", func(t *testing.T) {
		sku := "SAGA-LOST-ACK-1"
		e.seedStock(t, ctx, tenant, sku, 1)
		orderID := uuid.Must(uuid.NewV7())
		r1, _, err := e.invStore.Reserve(ctx, buyer, stock.ReserveRequest{
			OrderID: orderID, SKU: sku, Quantity: 1, Key: uuid.Must(uuid.NewV7()),
		})
		if err != nil {
			t.Fatal(err)
		}

		p1 := uuid.Must(uuid.NewV7()).String()
		e.sim.QueueCharge(p1, paymenttest.ChargeAction{DeclineCode: "card_declined"})
		if _, err := e.payInsert.Start(ctx, payenqueue.Spec{
			PaymentID:     p1,
			TenantID:      tenant.String(),
			PrincipalID:   buyer.PrincipalID.String(),
			ReservationID: r1.ID.String(),
			OrderID:       orderID.String(),
			AmountMinor:   1800,
			Currency:      "USD",
			PaymentToken:  "tok_synth_ok",
			PayBy:         time.Now().UTC().Add(5 * time.Minute),
		}); err != nil {
			t.Fatal(err)
		}

		w := startProc(t, e.payWorkerBin, "-f", e.paymentsWorkerConfig(t, e.sim.Config()))
		relay := startProc(t, e.payRelayBin, "-f", e.paymentsRelayConfig(t))
		e.waitCond(t, ctx, e.payAdmin, `SELECT EXISTS (
			SELECT FROM app.river_job j
			JOIN app.payments p ON p.outcome_event_id::text = j.args->>'event_id'
			WHERE p.payment_id = $1 AND j.queue = 'publish' AND j.state = 'completed'
		)`, p1)
		w.stop(t, false)
		relay.stop(t, false)

		eventID := e.paymentOutcomeEventID(t, ctx, p1)

		jsClient, err := jetstream.Open(ctx, e.brk.Config(broker.Subscriber))
		if err != nil {
			t.Fatal(err)
		}
		cons, err := jsClient.Bind(ctx, jetstream.ConsumerSpec{Stream: subscriber.Stream, Durable: subscriber.DefaultDurable, Subject: subscriber.PaymentOutcome.Subject, HandlerBudget: inbox.HandlerBudget})
		if err != nil {
			t.Fatal(err)
		}
		batch, err := cons.Fetch(1, js.FetchMaxBytes(cons.CachedInfo().Config.MaxRequestMaxBytes), js.FetchMaxWait(2*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		rawMsg := <-batch.Messages()
		if rawMsg == nil {
			t.Fatalf("expected published payment outcome delivery: %v", batch.Error())
		}
		md, err := rawMsg.Metadata()
		if err != nil {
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
			t.Fatal(err)
		}
		if err := inbox.Process(ctx, e.invWorkerPool, d, apply); err != nil {
			t.Fatalf("first release inbox.Process failed: %v", err)
		}
		jsClient.Conn.Close()

		e.assertInboxRow(t, ctx, eventID, r1.ID)
		e.assertDecision(t, ctx, tenant, r1.ID, stock.OutcomeReleased, stock.ReasonPaymentDeclined, eventID, "payment:"+p1+":"+eventID.String())
		e.assertStock(t, ctx, tenant, sku, 1, 1)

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

		sub := startProc(t, e.invSubBin, "-f", e.inventorySubscriberConfig(t))
		infoFinal := e.waitConsumerIdle(t, ctx, infoBefore.Delivered.Consumer+1)
		sub.stop(t, false)
		if infoFinal.NumAckPending != 0 || infoFinal.NumPending != 0 || infoFinal.Delivered.Consumer <= infoBefore.Delivered.Consumer {
			t.Fatalf("redelivery did not acknowledge cleanly: before=%+v final=%+v", infoBefore, infoFinal)
		}

		e.assertStock(t, ctx, tenant, sku, 1, 1)
		var quarantineCount int
		if err := e.invAdmin.QueryRow(ctx, "SELECT count(*) FROM app.inbox_quarantine WHERE event_id = $1", eventID).Scan(&quarantineCount); err != nil {
			t.Fatal(err)
		}
		if quarantineCount != 0 {
			t.Fatalf("valid redelivery was quarantined: count=%d", quarantineCount)
		}

		replayed, err := e.invStore.Release(ctx, stock.Actor{TenantID: tenant, PrincipalID: e.sagaPrincipal}, stock.DecisionRequest{
			ReservationID: r1.ID,
			OrderID:       orderID,
			Key:           eventID,
			Reason:        stock.ReasonPaymentDeclined,
			EvidenceRef:   "payment:" + p1 + ":" + eventID.String(),
		})
		if err != nil || !replayed.Replayed || replayed.Outcome != stock.OutcomeReleased {
			t.Fatalf("direct Release replay got dec=%+v err=%v, want Replayed released", replayed, err)
		}
		e.assertStock(t, ctx, tenant, sku, 1, 1)
	})

	t.Run("uncertainty_outlives_pay_by_and_operator_continues", func(t *testing.T) {
		sku := "SAGA-UNCERTAIN-DEADLINE-1"
		e.seedStock(t, ctx, tenant, sku, 1)
		orderID := uuid.Must(uuid.NewV7())
		r1, _, err := e.invStore.Reserve(ctx, buyer, stock.ReserveRequest{
			OrderID: orderID, SKU: sku, Quantity: 1, Key: uuid.Must(uuid.NewV7()),
		})
		if err != nil {
			t.Fatal(err)
		}

		p1 := uuid.Must(uuid.NewV7()).String()
		payBy := time.Now().UTC().Add(1200 * time.Millisecond)
		e.sim.QueueCharge(p1, paymenttest.ChargeAction{DropAfterCommit: true})
		e.sim.QueueInquiry(p1, paymenttest.InquiryAction{Status: 503, ErrorCode: "gateway_down"})

		if _, err := e.payInsert.Start(ctx, payenqueue.Spec{
			PaymentID:     p1,
			TenantID:      tenant.String(),
			PrincipalID:   buyer.PrincipalID.String(),
			ReservationID: r1.ID.String(),
			OrderID:       orderID.String(),
			AmountMinor:   4200,
			Currency:      "USD",
			PaymentToken:  "tok_synth_ok",
			PayBy:         payBy,
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := e.payAdmin.Exec(ctx, "UPDATE app.river_job SET max_attempts = 2 WHERE queue = 'payments' AND args->>'payment_id' = $1", p1); err != nil {
			t.Fatal(err)
		}

		w1 := startProc(t, e.payWorkerBin, "-f", e.paymentsWorkerConfig(t, e.sim.Config()))
		e.waitCond(t, ctx, e.payAdmin, "SELECT status = 'uncertain' FROM app.payments WHERE payment_id = $1", p1)
		w1.stop(t, false)

		var (
			overdueState   string
			overdueAttempt int
		)
		if err := e.payAdmin.QueryRow(ctx, `SELECT state::text, attempt FROM app.river_job
			WHERE queue = 'payments' AND args->>'payment_id' = $1`, p1).Scan(&overdueState, &overdueAttempt); err != nil {
			t.Fatal(err)
		}
		if overdueAttempt != 1 || (overdueState != "retryable" && overdueState != "available") {
			t.Fatalf("expected overdue payment attempt 1 scheduled for automatic retry, got state=%q attempt=%d", overdueState, overdueAttempt)
		}
		e.assertSimulatorExact(t, ctx, r1.ID, 1, 0, 1)

		if wait := time.Until(payBy.Add(150 * time.Millisecond)); wait > 0 {
			time.Sleep(wait)
		}

		w2 := startProc(t, e.payWorkerBin, "-f", e.paymentsWorkerConfig(t, e.sim.Config()))
		relayOpen := startProc(t, e.payRelayBin, "-f", e.paymentsRelayConfig(t))
		subOpen := startProc(t, e.invSubBin, "-f", e.inventorySubscriberConfig(t))
		e.waitCond(t, ctx, e.payAdmin, `SELECT EXISTS (
			SELECT FROM app.payments p
			JOIN app.river_job j ON j.queue = 'payments' AND j.args->>'payment_id' = p.payment_id::text
			WHERE p.payment_id = $1 AND p.status = 'needs_reconciliation' AND j.state = 'cancelled' AND j.attempt = 2
		)`, p1)
		w2.stop(t, false)
		relayOpen.stop(t, false)
		subOpen.stop(t, false)

		e.assertSimulatorExact(t, ctx, r1.ID, 1, 1, 1)
		e.assertPaymentRows(t, ctx, p1, "needs_reconciliation", 0, 0)
		e.assertNoDecision(t, ctx, tenant, r1.ID)
		e.assertStock(t, ctx, tenant, sku, 1, 0)

		inspected := e.runPaymentRecover(t, ctx, payrecover.Approval{
			ID:        uuid.Must(uuid.NewV7()).String(),
			PaymentID: p1,
			Action:    payrecover.ActionInspect,
			Actor:     "ops-saga",
			Reason:    "inspect overdue uncertain payment",
		})
		if inspected.Status != "needs_reconciliation" || !inspected.HadUncertain || inspected.WithinPayWindow ||
			inspected.ReservationID != r1.ID.String() || inspected.OrderID != orderID.String() || inspected.LastErrorCode == "" {
			t.Fatalf("unexpected inspect report: %+v", inspected)
		}

		charges, err := e.sim.ChargesForReference(ctx, p1)
		if err != nil || len(charges) != 1 || charges[0].Status != "succeeded" {
			t.Fatalf("unexpected simulator charges: %+v err=%v", charges, err)
		}

		confirmed := e.runPaymentRecover(t, ctx, payrecover.Approval{
			ID:                    uuid.Must(uuid.NewV7()).String(),
			PaymentID:             p1,
			Action:                payrecover.ActionConfirmSucceeded,
			Actor:                 "ops-saga",
			Reason:                "provider verified settled charge",
			EvidenceRef:           "inc-saga-01",
			ExpectedStatus:        inspected.Status,
			ExpectedDispatchCount: inspected.DispatchCount,
			ExpectedInquiryCount:  inspected.InquiryCount,
			ExpectedJobState:      inspected.JobState,
			ExpectedJobAttempt:    inspected.JobAttempt,
			ProviderName:          "simpay",
			ProviderChargeID:      charges[0].ID,
			RequireProviderCheck:  true,
		})
		if confirmed.Status != "succeeded" || confirmed.OutcomeEventID == "" {
			t.Fatalf("unexpected confirm_succeeded report: %+v", confirmed)
		}

		beforeConfirmedDelivered := e.consumerDelivered(t, ctx)
		relay := startProc(t, e.payRelayBin, "-f", e.paymentsRelayConfig(t))
		sub := startProc(t, e.invSubBin, "-f", e.inventorySubscriberConfig(t))
		e.waitCond(t, ctx, e.invAdmin, "SELECT EXISTS (SELECT FROM app.stock_reservation_decision WHERE tenant_id = $1 AND reservation_id = $2)", tenant, r1.ID)
		e.waitConsumerIdle(t, ctx, beforeConfirmedDelivered+1)
		relay.stop(t, false)
		sub.stop(t, false)

		eventID := uuid.MustParse(confirmed.OutcomeEventID)
		e.assertSimulatorExact(t, ctx, r1.ID, 1, 2, 1)
		e.assertPaymentRows(t, ctx, p1, "succeeded", 1, 1)
		e.assertInboxRow(t, ctx, eventID, r1.ID)
		e.assertDecision(t, ctx, tenant, r1.ID, stock.OutcomeConfirmed, stock.ReasonPaymentSettled, eventID, "payment:"+p1+":"+eventID.String())
		e.assertStock(t, ctx, tenant, sku, 1, 0)

		skuDecline := "SAGA-UNCERTAIN-OP-DECLINE-1"
		e.seedStock(t, ctx, tenant, skuDecline, 1)
		orderDecline := uuid.Must(uuid.NewV7())
		rDec, _, err := e.invStore.Reserve(ctx, buyer, stock.ReserveRequest{
			OrderID: orderDecline, SKU: skuDecline, Quantity: 1, Key: uuid.Must(uuid.NewV7()),
		})
		if err != nil {
			t.Fatal(err)
		}
		pDec := uuid.Must(uuid.NewV7()).String()
		e.sim.QueueCharge(pDec, paymenttest.ChargeAction{DeclineCode: "fraud_suspected", DropAfterCommit: true})
		if _, err := e.payInsert.Start(ctx, payenqueue.Spec{
			PaymentID:     pDec,
			TenantID:      tenant.String(),
			PrincipalID:   buyer.PrincipalID.String(),
			ReservationID: rDec.ID.String(),
			OrderID:       orderDecline.String(),
			AmountMinor:   3100,
			Currency:      "USD",
			PaymentToken:  "tok_synth_ok",
			PayBy:         time.Now().UTC().Add(5 * time.Minute),
		}); err != nil {
			t.Fatal(err)
		}
		noLookupCfg := e.sim.Config()
		noLookupCfg.DisableLookupByRef = true
		wDec := startProc(t, e.payWorkerBin, "-f", e.paymentsWorkerConfig(t, noLookupCfg))
		e.waitCond(t, ctx, e.payAdmin, "SELECT status = 'needs_reconciliation' FROM app.payments WHERE payment_id = $1", pDec)
		wDec.stop(t, false)

		e.assertNoDecision(t, ctx, tenant, rDec.ID)
		e.assertStock(t, ctx, tenant, skuDecline, 1, 0)

		decInspected := e.runPaymentRecover(t, ctx, payrecover.Approval{
			ID: uuid.Must(uuid.NewV7()).String(), PaymentID: pDec, Action: payrecover.ActionInspect,
			Actor: "ops-saga", Reason: "inspect declined uncertain payment",
		})
		decCharges, err := e.sim.ChargesForReference(ctx, pDec)
		if err != nil || len(decCharges) != 1 || decCharges[0].Status != "declined" {
			t.Fatalf("unexpected declined simulator charges: %+v err=%v", decCharges, err)
		}
		decRep := e.runPaymentRecover(t, ctx, payrecover.Approval{
			ID:                    uuid.Must(uuid.NewV7()).String(),
			PaymentID:             pDec,
			Action:                payrecover.ActionConfirmDeclined,
			Actor:                 "ops-saga",
			Reason:                "provider verified terminal decline",
			EvidenceRef:           "inc-saga-02",
			ExpectedStatus:        decInspected.Status,
			ExpectedDispatchCount: decInspected.DispatchCount,
			ExpectedInquiryCount:  decInspected.InquiryCount,
			ExpectedJobState:      decInspected.JobState,
			ExpectedJobAttempt:    decInspected.JobAttempt,
			ProviderName:          "simpay",
			ProviderChargeID:      decCharges[0].ID,
			DeclineCode:           "fraud_suspected",
			RequireProviderCheck:  true,
		})
		beforeDeclinedDelivered := e.consumerDelivered(t, ctx)
		relay2 := startProc(t, e.payRelayBin, "-f", e.paymentsRelayConfig(t))
		sub2 := startProc(t, e.invSubBin, "-f", e.inventorySubscriberConfig(t))
		e.waitCond(t, ctx, e.invAdmin, "SELECT EXISTS (SELECT FROM app.stock_reservation_decision WHERE tenant_id = $1 AND reservation_id = $2)", tenant, rDec.ID)
		e.waitConsumerIdle(t, ctx, beforeDeclinedDelivered+1)
		relay2.stop(t, false)
		sub2.stop(t, false)

		decEventID := uuid.MustParse(decRep.OutcomeEventID)
		e.assertInboxRow(t, ctx, decEventID, rDec.ID)
		e.assertDecision(t, ctx, tenant, rDec.ID, stock.OutcomeReleased, stock.ReasonPaymentDeclined, decEventID, "payment:"+pDec+":"+decEventID.String())
		e.assertStock(t, ctx, tenant, skuDecline, 1, 1)
	})

	t.Run("stale_r1_outcome_after_r2_takes_unit", func(t *testing.T) {
		sku := "SAGA-R1-R2-1"
		e.seedStock(t, ctx, tenant, sku, 1)
		orderID := uuid.Must(uuid.NewV7())
		r1, _, err := e.invStore.Reserve(ctx, buyer, stock.ReserveRequest{
			OrderID: orderID, SKU: sku, Quantity: 1, Key: uuid.Must(uuid.NewV7()),
		})
		if err != nil {
			t.Fatal(err)
		}

		p1 := uuid.Must(uuid.NewV7()).String()
		e.sim.QueueCharge(p1, paymenttest.ChargeAction{DeclineCode: "insufficient_funds"})
		if _, err := e.payInsert.Start(ctx, payenqueue.Spec{
			PaymentID:     p1,
			TenantID:      tenant.String(),
			PrincipalID:   buyer.PrincipalID.String(),
			ReservationID: r1.ID.String(),
			OrderID:       orderID.String(),
			AmountMinor:   1900,
			Currency:      "USD",
			PaymentToken:  "tok_synth_ok",
			PayBy:         time.Now().UTC().Add(5 * time.Minute),
		}); err != nil {
			t.Fatal(err)
		}

		w := startProc(t, e.payWorkerBin, "-f", e.paymentsWorkerConfig(t, e.sim.Config()))
		relay := startProc(t, e.payRelayBin, "-f", e.paymentsRelayConfig(t))
		sub := startProc(t, e.invSubBin, "-f", e.inventorySubscriberConfig(t))
		e.waitCond(t, ctx, e.invAdmin, "SELECT EXISTS (SELECT FROM app.stock_reservation_decision WHERE tenant_id = $1 AND reservation_id = $2)", tenant, r1.ID)
		w.stop(t, false)
		relay.stop(t, false)

		eventID1 := e.paymentOutcomeEventID(t, ctx, p1)
		e.assertDecision(t, ctx, tenant, r1.ID, stock.OutcomeReleased, stock.ReasonPaymentDeclined, eventID1, "payment:"+p1+":"+eventID1.String())
		e.assertStock(t, ctx, tenant, sku, 1, 1)

		if _, err := e.payInsert.Start(ctx, payenqueue.Spec{
			PaymentID:     uuid.Must(uuid.NewV7()).String(),
			TenantID:      tenant.String(),
			PrincipalID:   buyer.PrincipalID.String(),
			ReservationID: r1.ID.String(),
			OrderID:       orderID.String(),
			AmountMinor:   1900,
			Currency:      "USD",
			PaymentToken:  "tok_synth_retry_old_res",
			PayBy:         time.Now().UTC().Add(5 * time.Minute),
		}); !errors.Is(err, payenqueue.ErrReservationPaymentExists) {
			t.Fatalf("second payment on declined R1 = %v, want ErrReservationPaymentExists", err)
		}

		r2, _, err := e.invStore.Reserve(ctx, buyer, stock.ReserveRequest{
			OrderID: orderID, SKU: sku, Quantity: 1, Key: uuid.Must(uuid.NewV7()),
		})
		if err != nil {
			t.Fatal(err)
		}
		e.assertStock(t, ctx, tenant, sku, 1, 0)

		replayed, err := e.invStore.Release(ctx, stock.Actor{TenantID: tenant, PrincipalID: e.sagaPrincipal}, stock.DecisionRequest{
			ReservationID: r1.ID,
			OrderID:       orderID,
			Key:           eventID1,
			Reason:        stock.ReasonPaymentDeclined,
			EvidenceRef:   "payment:" + p1 + ":" + eventID1.String(),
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
		applyDup, err := subscriber.NewApply(e.sagaPrincipal, subscriber.AuthorizePrincipal(e.sagaPrincipal))
		if err != nil {
			t.Fatal(err)
		}
		if err := inbox.Process(ctx, e.invWorkerPool, inbox.Delivery{
			LogicalConsumer: subscriber.LogicalConsumer,
			Stream:          subscriber.Stream,
			Generation:      "g1",
			Sequence:        origSeq,
			Message:         event.Message{Subject: origRaw.Subject, Header: origRaw.Header, Data: origRaw.Data},
		}, applyDup); err != nil {
			t.Fatalf("stale exact redelivery of R1 failed: %v", err)
		}
		var dupQuarantine int
		if err := e.invAdmin.QueryRow(ctx, "SELECT count(*) FROM app.inbox_quarantine WHERE event_id = $1", eventID1).Scan(&dupQuarantine); err != nil {
			t.Fatal(err)
		}
		if dupQuarantine != 0 {
			t.Fatalf("exact stale redelivery of R1 was quarantined: %d", dupQuarantine)
		}
		e.assertStock(t, ctx, tenant, sku, 1, 0)

		pubClient, err := jetstream.Open(ctx, e.brk.Config(broker.Publisher))
		if err != nil {
			t.Fatal(err)
		}
		defer pubClient.Conn.Close()

		beforeConflictsDelivered := e.consumerDelivered(t, ctx)
		staleDeclineID := uuid.Must(uuid.NewV7())
		staleDeclineMsg, err := outcome.Encode(payworker.Outcome{
			EventID:          staleDeclineID.String(),
			TenantID:         tenant.String(),
			PaymentID:        p1,
			ReservationID:    r1.ID.String(),
			OrderID:          orderID.String(),
			Status:           provider.StatusDeclined,
			ProviderName:     "simpay",
			ProviderChargeID: "chg_stale_r1",
			DeclineCode:      "insufficient_funds",
			EvidenceSource:   payworker.EvidenceProviderInquiry,
			DecidedAt:        time.Now().UTC(),
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pubClient.Publish(ctx, subscriber.Stream, &nats.Msg{
			Subject: staleDeclineMsg.Subject, Header: staleDeclineMsg.Header, Data: staleDeclineMsg.Data,
		}); err != nil {
			t.Fatal(err)
		}

		contradictoryID := uuid.Must(uuid.NewV7())
		contradictoryMsg, err := outcome.Encode(payworker.Outcome{
			EventID:          contradictoryID.String(),
			TenantID:         tenant.String(),
			PaymentID:        p1,
			ReservationID:    r1.ID.String(),
			OrderID:          orderID.String(),
			Status:           provider.StatusSucceeded,
			ProviderName:     "simpay",
			ProviderChargeID: "chg_contradict_r1",
			EvidenceSource:   payworker.EvidenceProviderInquiry,
			DecidedAt:        time.Now().UTC(),
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pubClient.Publish(ctx, subscriber.Stream, &nats.Msg{
			Subject: contradictoryMsg.Subject, Header: contradictoryMsg.Header, Data: contradictoryMsg.Data,
		}); err != nil {
			t.Fatal(err)
		}

		e.waitCond(t, ctx, e.invAdmin, `SELECT count(*) = 2 FROM app.inbox_quarantine
			WHERE event_id IN ($1, $2) AND failure_code = 'conflict'`, staleDeclineID, contradictoryID)
		e.waitConsumerIdle(t, ctx, beforeConflictsDelivered+2)
		sub.stop(t, false)

		e.assertDecision(t, ctx, tenant, r1.ID, stock.OutcomeReleased, stock.ReasonPaymentDeclined, eventID1, "payment:"+p1+":"+eventID1.String())
		e.assertNoDecision(t, ctx, tenant, r2.ID)
		gotR2, err := e.invStore.Get(ctx, buyer, r2.ID)
		if err != nil || gotR2.State != stock.StateReserved {
			t.Fatalf("R2 affected by stale R1 outcomes: %+v err=%v", gotR2, err)
		}
		e.assertStock(t, ctx, tenant, sku, 1, 0)

		var conflictCaseID string
		if err := e.invAdmin.QueryRow(ctx, "SELECT quarantine_id::text FROM app.inbox_quarantine WHERE event_id = $1", contradictoryID).Scan(&conflictCaseID); err != nil {
			t.Fatal(err)
		}
		match, err := subscriber.NewMatch(e.sagaPrincipal)
		if err != nil {
			t.Fatal(err)
		}
		apply, err := subscriber.NewApply(e.sagaPrincipal, subscriber.AuthorizePrincipal(e.sagaPrincipal))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := redrive.Run(ctx, e.invWorkerPool, redrive.Approval{
			ID: uuid.Must(uuid.NewV7()).String(), Actor: "ops-inv", Consumer: subscriber.LogicalConsumer,
			CaseID: conflictCaseID, Action: redrive.ActionRedrive, Reason: "test conflict refusal",
			Budget: 1,
		}, redrive.Handler{Apply: apply, Match: match}); !errors.Is(err, redrive.ErrDenied) {
			t.Fatalf("redrive of conflict quarantine returned %v, want ErrDenied", err)
		}

		missingClosedID := uuid.Must(uuid.NewV7())
		missingClosedMsg, err := outcome.Encode(payworker.Outcome{
			EventID:          missingClosedID.String(),
			TenantID:         tenant.String(),
			PaymentID:        p1,
			ReservationID:    r1.ID.String(),
			OrderID:          orderID.String(),
			Status:           provider.StatusSucceeded,
			ProviderName:     "simpay",
			ProviderChargeID: "chg_missing_closed_r1",
			EvidenceSource:   payworker.EvidenceProviderInquiry,
			DecidedAt:        time.Now().UTC(),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := inbox.Transact(ctx, e.invWorkerPool, func(tx pgx.Tx) error {
			return inbox.CaptureTx(ctx, tx, inbox.Delivery{
				LogicalConsumer: subscriber.LogicalConsumer,
				Stream:          subscriber.Stream,
				Generation:      "g1-match",
				Sequence:        1,
				Message:         missingClosedMsg,
			}, inbox.Missing)
		}); err != nil {
			t.Fatal(err)
		}
		var missingClosedCaseID string
		if err := e.invAdmin.QueryRow(ctx, "SELECT quarantine_id::text FROM app.inbox_quarantine WHERE event_id = $1", missingClosedID).Scan(&missingClosedCaseID); err != nil {
			t.Fatal(err)
		}
		if _, err := redrive.Run(ctx, e.invWorkerPool, redrive.Approval{
			ID: uuid.Must(uuid.NewV7()).String(), Actor: "ops-inv", Consumer: subscriber.LogicalConsumer,
			CaseID: missingClosedCaseID, Action: redrive.ActionRedrive, Reason: "test match refuses closed reservation",
			Budget: 1,
		}, redrive.Handler{Apply: apply, Match: match}); !errors.Is(err, redrive.ErrDenied) {
			t.Fatalf("redrive of missing case for closed R1 returned %v, want ErrDenied", err)
		}
		var startedCount int
		if err := e.invAdmin.QueryRow(ctx, "SELECT count(*) FROM app.inbox_recovery WHERE quarantine_id = $1 AND action = 'redrive' AND result <> 'refused'", missingClosedCaseID).Scan(&startedCount); err != nil {
			t.Fatal(err)
		}
		if startedCount != 0 {
			t.Fatalf("match-refused redrive consumed budget: started=%d", startedCount)
		}

		missingWrongOrderID := uuid.Must(uuid.NewV7())
		missingWrongOrderMsg, err := outcome.Encode(payworker.Outcome{
			EventID:          missingWrongOrderID.String(),
			TenantID:         tenant.String(),
			PaymentID:        uuid.Must(uuid.NewV7()).String(),
			ReservationID:    r2.ID.String(),
			OrderID:          uuid.Must(uuid.NewV7()).String(),
			Status:           provider.StatusDeclined,
			ProviderName:     "simpay",
			ProviderChargeID: "chg_missing_wrong_order",
			DeclineCode:      "card_declined",
			EvidenceSource:   payworker.EvidenceProviderInquiry,
			DecidedAt:        time.Now().UTC(),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := inbox.Transact(ctx, e.invWorkerPool, func(tx pgx.Tx) error {
			return inbox.CaptureTx(ctx, tx, inbox.Delivery{
				LogicalConsumer: subscriber.LogicalConsumer,
				Stream:          subscriber.Stream,
				Generation:      "g1-match",
				Sequence:        2,
				Message:         missingWrongOrderMsg,
			}, inbox.Missing)
		}); err != nil {
			t.Fatal(err)
		}
		var missingWrongOrderCaseID string
		if err := e.invAdmin.QueryRow(ctx, "SELECT quarantine_id::text FROM app.inbox_quarantine WHERE event_id = $1", missingWrongOrderID).Scan(&missingWrongOrderCaseID); err != nil {
			t.Fatal(err)
		}
		if _, err := redrive.Run(ctx, e.invWorkerPool, redrive.Approval{
			ID: uuid.Must(uuid.NewV7()).String(), Actor: "ops-inv", Consumer: subscriber.LogicalConsumer,
			CaseID: missingWrongOrderCaseID, Action: redrive.ActionRedrive, Reason: "test match refuses wrong order",
			Budget: 1,
		}, redrive.Handler{Apply: apply, Match: match}); !errors.Is(err, redrive.ErrDenied) {
			t.Fatalf("redrive of missing case with wrong order returned %v, want ErrDenied", err)
		}
		e.assertNoDecision(t, ctx, tenant, r2.ID)
		e.assertStock(t, ctx, tenant, sku, 1, 0)

		origDelivery := inbox.Delivery{
			LogicalConsumer: subscriber.LogicalConsumer,
			Stream:          subscriber.Stream,
			Generation:      "g1",
			Sequence:        origSeq,
			Message:         event.Message{Subject: origRaw.Subject, Header: origRaw.Header, Data: origRaw.Data},
		}
		wrongPrincipalMatch, err := subscriber.NewMatch(uuid.Must(uuid.NewV7()))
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

		p2 := uuid.Must(uuid.NewV7()).String()
		if _, err := e.payInsert.Start(ctx, payenqueue.Spec{
			PaymentID:     p2,
			TenantID:      tenant.String(),
			PrincipalID:   buyer.PrincipalID.String(),
			ReservationID: r2.ID.String(),
			OrderID:       orderID.String(),
			AmountMinor:   1900,
			Currency:      "USD",
			PaymentToken:  "tok_synth_ok",
			PayBy:         time.Now().UTC().Add(5 * time.Minute),
		}); err != nil {
			t.Fatal(err)
		}
		beforeR2Delivered := e.consumerDelivered(t, ctx)
		w2 := startProc(t, e.payWorkerBin, "-f", e.paymentsWorkerConfig(t, e.sim.Config()))
		relay2 := startProc(t, e.payRelayBin, "-f", e.paymentsRelayConfig(t))
		sub2 := startProc(t, e.invSubBin, "-f", e.inventorySubscriberConfig(t))
		e.waitCond(t, ctx, e.invAdmin, "SELECT EXISTS (SELECT FROM app.stock_reservation_decision WHERE tenant_id = $1 AND reservation_id = $2)", tenant, r2.ID)
		e.waitConsumerIdle(t, ctx, beforeR2Delivered+1)
		w2.stop(t, false)
		relay2.stop(t, false)
		sub2.stop(t, false)

		eventID2 := e.paymentOutcomeEventID(t, ctx, p2)
		e.assertSimulatorExact(t, ctx, r2.ID, 1, 0, 1)
		e.assertDecision(t, ctx, tenant, r2.ID, stock.OutcomeConfirmed, stock.ReasonPaymentSettled, eventID2, "payment:"+p2+":"+eventID2.String())
		e.assertDecision(t, ctx, tenant, r1.ID, stock.OutcomeReleased, stock.ReasonPaymentDeclined, eventID1, "payment:"+p1+":"+eventID1.String())
		e.assertStock(t, ctx, tenant, sku, 1, 0)
	})

	t.Run("delivery_commits_during_match", func(t *testing.T) {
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
			{"wrong_principal", uuid.Must(uuid.NewV7()), inbox.ErrConflict},
		} {
			t.Run(tc.name, func(t *testing.T) {
				match, err := subscriber.NewMatch(tc.principal)
				if err != nil {
					t.Fatal(err)
				}
				sku := "SAGA-MATCH-" + tc.name
				e.seedStock(t, ctx, tenant, sku, 1)
				r, _, err := e.invStore.Reserve(ctx, buyer, stock.ReserveRequest{
					OrderID: uuid.Must(uuid.NewV7()), SKU: sku, Quantity: 1, Key: uuid.Must(uuid.NewV7()),
				})
				if err != nil {
					t.Fatal(err)
				}
				eventID := uuid.Must(uuid.NewV7())
				paymentID := uuid.Must(uuid.NewV7()).String()
				msg, err := outcome.Encode(payworker.Outcome{
					EventID: eventID.String(), TenantID: tenant.String(), PaymentID: paymentID,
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
				e.assertDecision(t, ctx, tenant, r.ID, stock.OutcomeReleased, stock.ReasonCancelledBeforePayment, eventID, "payment:"+paymentID+":"+eventID.String())
				e.assertStock(t, ctx, tenant, sku, 1, 1)
			})
		}
	})

	reconcileConfig := func(t *testing.T, consumer, generation string) string {
		t.Helper()
		return writeJSONConfig(t, "reconcile.json", map[string]any{
			"Postgres":        e.cluster.Config("inventory_worker"),
			"JetStream":       e.brk.Config(broker.Recovery),
			"LogicalConsumer": consumer,
			"Durable":         subscriber.DefaultDurable,
			"Generation":      generation,
		})
	}

	t.Run("inbox_rejects_padded_registration", func(t *testing.T) {
		for _, cfg := range []string{
			reconcileConfig(t, subscriber.LogicalConsumer+" ", "g-invalid"),
			reconcileConfig(t, subscriber.LogicalConsumer, "g-invalid "),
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
	})

	publishMissedRelease := func(t *testing.T, sku string) (stock.Reservation, string, uuid.UUID, uint64) {
		t.Helper()
		e.seedStock(t, ctx, tenant, sku, 1)
		orderID := uuid.Must(uuid.NewV7())
		r1, _, err := e.invStore.Reserve(ctx, buyer, stock.ReserveRequest{
			OrderID: orderID, SKU: sku, Quantity: 1, Key: uuid.Must(uuid.NewV7()),
		})
		if err != nil {
			t.Fatal(err)
		}

		p1 := uuid.Must(uuid.NewV7()).String()
		eventID := uuid.Must(uuid.NewV7())
		msg, err := outcome.Encode(payworker.Outcome{
			EventID:        eventID.String(),
			TenantID:       tenant.String(),
			PaymentID:      p1,
			ReservationID:  r1.ID.String(),
			OrderID:        orderID.String(),
			Status:         provider.StatusDeclined,
			DeclineCode:    "expired_before_dispatch",
			EvidenceSource: payworker.EvidencePreSendRejected,
			DecidedAt:      time.Now().UTC(),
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

	captureMissedRelease := func(t *testing.T, cfg, consumer, generation string, eventID uuid.UUID, sequence uint64, flags ...string) string {
		t.Helper()
		args := append([]string{"-f", cfg, "-window", "0s"}, flags...)
		recCmd := exec.CommandContext(ctx, e.invReconcileBin, args...)
		recOut, err := recCmd.CombinedOutput()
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

	runRedrive := func(t *testing.T, consumer, caseID string) ([]byte, error) {
		t.Helper()
		redriveCfgPath := writeJSONConfig(t, "redrive.json", map[string]any{
			"Postgres": e.cluster.Config("inventory_worker"),
			"Approval": redrive.Approval{
				ID: uuid.Must(uuid.NewV7()).String(), Actor: "ops-inv", Consumer: consumer,
				CaseID: caseID, Action: redrive.ActionRedrive, Reason: "redrive captured missed release", Budget: 1,
			},
		})
		return exec.CommandContext(ctx, e.invRedriveBin, "-f", redriveCfgPath).CombinedOutput()
	}

	redriveRelease := func(t *testing.T, consumer, caseID string) {
		t.Helper()
		redriveOut, err := runRedrive(t, consumer, caseID)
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

	t.Run("inbox_reconcile_and_redrive_complete_missed_release", func(t *testing.T) {
		const sku = "SAGA-REDRIVE-1"
		r1, p1, eventID, seq := publishMissedRelease(t, sku)
		recCfgPath := reconcileConfig(t, subscriber.LogicalConsumer, "g1")
		caseID := captureMissedRelease(t, recCfgPath, subscriber.LogicalConsumer, "g1", eventID, seq, "-init", "-start", "1")
		e.assertNoDecision(t, ctx, tenant, r1.ID)
		e.assertStock(t, ctx, tenant, sku, 1, 0)

		redriveRelease(t, subscriber.LogicalConsumer, caseID)
		e.assertInboxRow(t, ctx, eventID, r1.ID)
		e.assertDecision(t, ctx, tenant, r1.ID, stock.OutcomeReleased, stock.ReasonCancelledBeforePayment, eventID, "payment:"+p1+":"+eventID.String())
		e.assertStock(t, ctx, tenant, sku, 1, 1)

		recAgainCmd := exec.CommandContext(ctx, e.invReconcileBin, "-f", recCfgPath, "-window", "0s")
		recAgainOut, err := recAgainCmd.CombinedOutput()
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
		sub := startProc(t, e.invSubBin, "-f", e.inventorySubscriberConfig(t))
		e.waitConsumerIdle(t, ctx, beforeRedriveDelivered+1)
		sub.stop(t, false)
		e.assertStock(t, ctx, tenant, sku, 1, 1)
	})

	t.Run("subscriber_startup_failure_and_busy_handler_stop", func(t *testing.T) {
		badCfgPath := filepath.Join(t.TempDir(), "missing.yaml")
		badOut, err := exec.CommandContext(ctx, e.invSubBin, "-f", badCfgPath).CombinedOutput()
		if err == nil || !strings.Contains(string(badOut), subscriber.ErrConfig.Error()) {
			t.Fatalf("missing config startup got err=%v out=%q", err, badOut)
		}

		wrongRoleCfg := writeJSONConfig(t, "wrong-role.yaml", map[string]any{
			"Postgres":        e.cluster.Config("inventory_app"),
			"JetStream":       e.brk.Config(broker.Subscriber),
			"LogicalConsumer": subscriber.LogicalConsumer,
			"Durable":         subscriber.DefaultDurable,
			"Generation":      "g1",
		})
		roleOut, err := exec.CommandContext(ctx, e.invSubBin, "-f", wrongRoleCfg).CombinedOutput()
		if err == nil || !strings.Contains(string(roleOut), subscriber.ErrConfig.Error()) {
			t.Fatalf("wrong role startup got err=%v out=%q", err, roleOut)
		}

		sku := "SAGA-BUSY-STOP-1"
		e.seedStock(t, ctx, tenant, sku, 1)
		orderID := uuid.Must(uuid.NewV7())
		rBusy, _, err := e.invStore.Reserve(ctx, buyer, stock.ReserveRequest{
			OrderID: orderID, SKU: sku, Quantity: 1, Key: uuid.Must(uuid.NewV7()),
		})
		if err != nil {
			t.Fatal(err)
		}

		pBusy := uuid.Must(uuid.NewV7()).String()
		busyEventID := uuid.Must(uuid.NewV7())
		busyMsg, err := outcome.Encode(payworker.Outcome{
			EventID:          busyEventID.String(),
			TenantID:         tenant.String(),
			PaymentID:        pBusy,
			ReservationID:    rBusy.ID.String(),
			OrderID:          orderID.String(),
			Status:           provider.StatusDeclined,
			ProviderName:     "simpay",
			ProviderChargeID: "chg_busy_stop",
			DeclineCode:      "card_declined",
			EvidenceSource:   payworker.EvidenceProviderDirect,
			DecidedAt:        time.Now().UTC(),
		})
		if err != nil {
			t.Fatal(err)
		}
		pubClient, err := jetstream.Open(ctx, e.brk.Config(broker.Publisher))
		if err != nil {
			t.Fatal(err)
		}
		defer pubClient.Conn.Close()
		beforeBusyDelivered := e.consumerDelivered(t, ctx)
		if _, err := pubClient.Publish(ctx, subscriber.Stream, &nats.Msg{
			Subject: busyMsg.Subject, Header: busyMsg.Header, Data: busyMsg.Data,
		}); err != nil {
			t.Fatal(err)
		}

		if _, err := e.invAdmin.Exec(ctx, "REVOKE UPDATE (available) ON app.stock_item FROM inventory_worker"); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_, _ = e.invAdmin.Exec(context.Background(), "GRANT UPDATE (available) ON app.stock_item TO inventory_worker")
		})
		accessOut, err := exec.CommandContext(ctx, e.invSubBin, "-f", e.inventorySubscriberConfig(t)).CombinedOutput()
		if err == nil || !strings.Contains(string(accessOut), subscriber.ErrAccess.Error()) || strings.Contains(string(accessOut), "inventory_subscriber_ready") {
			t.Fatalf("revoked grant startup got err=%v out=%q", err, accessOut)
		}
		if got := e.consumerDelivered(t, ctx); got != beforeBusyDelivered {
			t.Fatalf("revoked grant startup pulled waiting event: delivered=%d want %d", got, beforeBusyDelivered)
		}
		if _, err := e.invAdmin.Exec(ctx, "GRANT UPDATE (available) ON app.stock_item TO inventory_worker"); err != nil {
			t.Fatal(err)
		}

		wrongDurableCfg := writeJSONConfig(t, "wrong-durable.yaml", map[string]any{
			"Postgres":        e.cluster.Config("inventory_worker"),
			"JetStream":       e.brk.Config(broker.Subscriber),
			"LogicalConsumer": subscriber.LogicalConsumer,
			"Durable":         "DOES_NOT_EXIST",
			"Generation":      "g1",
		})
		durOut, err := exec.CommandContext(ctx, e.invSubBin, "-f", wrongDurableCfg).CombinedOutput()
		if err == nil || strings.TrimSpace(string(durOut)) != "inventory subscriber failed "+jetstream.ErrUnavailable.Error() {
			t.Fatalf("wrong durable startup got err=%v out=%q", err, durOut)
		}
		if got := e.consumerDelivered(t, ctx); got != beforeBusyDelivered {
			t.Fatalf("wrong durable startup pulled waiting event: delivered=%d want %d", got, beforeBusyDelivered)
		}

		if _, err := e.invAdmin.Exec(ctx, `CREATE OR REPLACE FUNCTION app.saga_busy_pause() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			PERFORM pg_sleep(0.14);
			RETURN NEW;
		END;
		$$`); err != nil {
			t.Fatal(err)
		}
		if _, err := e.invAdmin.Exec(ctx, `CREATE TRIGGER saga_busy_pause_trg
			BEFORE INSERT ON app.stock_reservation_decision
			FOR EACH ROW
			WHEN (NEW.reservation_id = '`+rBusy.ID.String()+`'::uuid)
			EXECUTE FUNCTION app.saga_busy_pause()`); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_, _ = e.invAdmin.Exec(context.Background(), "DROP TRIGGER IF EXISTS saga_busy_pause_trg ON app.stock_reservation_decision")
			_, _ = e.invAdmin.Exec(context.Background(), "DROP FUNCTION IF EXISTS app.saga_busy_pause()")
		})

		sub := startProc(t, e.invSubBin, "-f", e.inventorySubscriberConfig(t))
		sleepDeadline := time.Now().Add(10 * time.Second)
		inHandler := false
		for time.Now().Before(sleepDeadline) {
			if err := e.invAdmin.QueryRow(ctx, `SELECT EXISTS (
				SELECT FROM pg_stat_activity
				WHERE datname = 'inventory' AND usename = 'inventory_worker' AND wait_event = 'PgSleep'
			)`).Scan(&inHandler); err != nil {
				t.Fatal(err)
			}
			if inHandler {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		if !inHandler {
			t.Fatalf("subscriber never entered busy handler:\n%s", sub.logs.String())
		}

		if err := sub.cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		select {
		case exitErr := <-sub.done:
			sub.cmd = nil
			if exitErr != nil {
				t.Fatalf("subscriber failed graceful drain after busy handler: %v\n%s", exitErr, sub.logs.String())
			}
		case <-time.After(10 * time.Second):
			sub.stop(t, true)
			t.Fatalf("subscriber did not exit after busy handler:\n%s", sub.logs.String())
		}

		logs := sub.logs.String()
		readyIdx := strings.Index(logs, "inventory_subscriber_ready")
		recvIdx := strings.Index(logs, "inbox_received")
		stopIdx := strings.Index(logs, "inventory_subscriber_stopping")
		ackIdx := strings.Index(logs, "inbox_acknowledged")
		drainIdx := strings.Index(logs, "inventory_subscriber_drained")
		if readyIdx < 0 || recvIdx <= readyIdx || stopIdx <= recvIdx || ackIdx <= stopIdx || drainIdx <= ackIdx {
			t.Fatalf("expected busy drain order ready < received < stopping < acknowledged < drained, got:\n%s", logs)
		}
		e.assertInboxRow(t, ctx, busyEventID, rBusy.ID)
		e.assertDecision(t, ctx, tenant, rBusy.ID, stock.OutcomeReleased, stock.ReasonPaymentDeclined, busyEventID, "payment:"+pBusy+":"+busyEventID.String())
		e.assertStock(t, ctx, tenant, sku, 1, 1)
		e.waitConsumerIdle(t, ctx, beforeBusyDelivered+1)
	})

	t.Run("legacy_payment_without_order_id_fails_closed", func(t *testing.T) {
		legacyPayID := uuid.Must(uuid.NewV7())
		legacyResID := uuid.Must(uuid.NewV7())
		ins, err := jobenqueue.NewInserter()
		if err != nil {
			t.Fatal(err)
		}
		tx, err := e.payAdmin.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = postgres.Rollback(ctx, tx) }()
		if _, err := tx.Exec(ctx, `INSERT INTO app.payments
			(payment_id, tenant_id, principal_id, reservation_id, order_id, amount_minor, currency, payment_token, pay_by)
			VALUES ($1, $2, $3, $4, NULL, 1200, 'USD', 'tok_legacy', now() + interval '5 minutes')`,
			legacyPayID, tenant, buyer.PrincipalID, legacyResID); err != nil {
			t.Fatal(err)
		}
		if _, err := ins.InsertTx(ctx, tx, payenqueue.Args{PaymentID: legacyPayID.String()}, &river.InsertOpts{Queue: payenqueue.Queue}); err != nil {
			t.Fatal(err)
		}
		if err := postgres.Commit(ctx, tx); err != nil {
			t.Fatal(err)
		}

		w := startProc(t, e.payWorkerBin, "-f", e.paymentsWorkerConfig(t, e.sim.Config()))
		e.waitCond(t, ctx, e.payAdmin, `SELECT EXISTS (
			SELECT FROM app.river_job
			WHERE queue = 'payments' AND args->>'payment_id' = $1 AND state = 'cancelled' AND attempt = 1
		)`, legacyPayID.String())
		w.stop(t, false)

		if !strings.Contains(w.logs.String(), "payment_reconciliation_required") {
			t.Fatalf("expected payment_reconciliation_required cancel reason in worker logs:\n%s", w.logs.String())
		}
		e.assertSimulatorExact(t, ctx, legacyResID, 0, 0, 0)
		e.assertPaymentRows(t, ctx, legacyPayID.String(), "pending", 0, 0)
	})

	t.Run("inbox_reconcile_and_redrive_historical_consumer", func(t *testing.T) {
		const (
			consumer   = "inventory.payment_outcome "
			generation = "g-old "
			sku        = "SAGA-REDRIVE-HISTORICAL"
		)
		r, _, eventID, seq := publishMissedRelease(t, sku)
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
		cfg := reconcileConfig(t, consumer, generation)
		caseID := captureMissedRelease(t, cfg, consumer, generation, eventID, seq)
		if out, err := runRedrive(t, subscriber.LogicalConsumer, caseID); err == nil || strings.TrimSpace(string(out)) != redrive.ErrDenied.Error() {
			t.Fatalf("redrive with trimmed consumer got err=%v out=%q", err, out)
		}
		e.assertNoDecision(t, ctx, tenant, r.ID)
		e.assertStock(t, ctx, tenant, sku, 1, 0)

		redriveRelease(t, consumer, caseID)
		e.assertStock(t, ctx, tenant, sku, 1, 1)
		if out, err := runRedrive(t, consumer, caseID); err == nil || strings.TrimSpace(string(out)) != redrive.ErrDenied.Error() {
			t.Fatalf("second redrive got err=%v out=%q", err, out)
		}
		var applied bool
		if err := e.invAdmin.QueryRow(ctx, `SELECT count(*) = 1 AND bool_and(
			i.logical_consumer = $1 AND i.stream_generation = $2 AND i.stream_sequence = $3
			AND d.outcome = 'released' AND d.principal_id = '470d808b-7781-544a-8a3f-fc22f84dea99')
			FROM app.inbox i JOIN app.stock_reservation_decision d ON d.request_key = i.event_id
			WHERE i.event_id = $4 AND d.tenant_id = $5 AND d.reservation_id = $6`,
			consumer, generation, seq, eventID, tenant, r.ID).Scan(&applied); err != nil || !applied {
			t.Fatalf("historical consumer receipt and release mismatch: applied=%v err=%v", applied, err)
		}
		e.assertStock(t, ctx, tenant, sku, 1, 1)
	})
}
