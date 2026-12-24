//go:build integration

package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"

	"example.com/backend/examples/inventory/events/subscriber"
	"example.com/backend/examples/inventory/internal/stock"
	payenqueue "example.com/backend/examples/payments/enqueue"
	payrecover "example.com/backend/examples/payments/recover"
	"example.com/backend/internal/platform/inbox/reconcile"
	"example.com/backend/internal/platform/inbox/redrive"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/paymenttest"
)

type paymentSagaDiagRow struct {
	paymentID      string
	tenantID       string
	reservationID  string
	orderID        string
	status         string
	hadUncertain   bool
	factOutcome    *string
	outboxJobID    *int64
	outboxJobState *string
}

type inventorySagaDiagRow struct {
	tenantID      string
	reservationID string
	orderID       string
	sku           string
	quantity      int64
	skuAvailable  int64
}

type outboxBacklogDiagRow struct {
	jobID    int64
	eventID  string
	jobState string
}

type inboxSubDiagRow struct {
	logicalConsumer  string
	streamGeneration string
	throughSequence  int64
	pendingCount     int
}

type inboxQuarantineDiagRow struct {
	quarantineID    string
	logicalConsumer string
	streamSequence  int64
	eventID         *string
	failureCode     string
	resolutionState string
}

func readSagaDiagSQL(t *testing.T, rel string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", rel))
	if err != nil {
		t.Fatalf("read %s: %v", rel, err)
	}
	return string(raw)
}

func splitDiagStatements(src string) []string {
	var out []string
	for part := range strings.SplitSeq(src, ";") {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func assertInsufficientPrivilege(t *testing.T, err error, what string) {
	t.Helper()
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	if !ok || pgErr.Code != pgerrcode.InsufficientPrivilege {
		t.Fatalf("expected insufficient_privilege (42501) for %s, got %v", what, err)
	}
}

func queryPaymentsSagaRO(t *testing.T, ctx context.Context, conn *pgx.Conn, query string) []paymentSagaDiagRow {
	t.Helper()
	rows, err := conn.Query(ctx, query)
	if err != nil {
		t.Fatalf("payments_saga.sql: %v", err)
	}
	defer rows.Close()
	var out []paymentSagaDiagRow
	for rows.Next() {
		var (
			r                  paymentSagaDiagRow
			dedupeScope        *string
			dispatchCount      int64
			inquiryCount       int64
			uncertainSince     *time.Time
			lastDispatchedAt   *time.Time
			lastInquiredAt     *time.Time
			payBy              time.Time
			providerName       *string
			providerChargeID   *string
			lastErrorCode      *string
			outcomeEventID     *string
			factEvidenceSource *string
			payJobID           *int64
			payJobState        *string
			payJobAttempt      *int
			payJobMaxAttempts  *int
			outboxStream       *string
			outboxSequence     *string
			opRef              *string
		)
		if err := rows.Scan(
			&r.paymentID, &r.tenantID, &r.reservationID, &r.orderID, &r.status,
			&r.hadUncertain, &dedupeScope, &dispatchCount, &inquiryCount, &uncertainSince,
			&lastDispatchedAt, &lastInquiredAt, &payBy, &providerName, &providerChargeID,
			&lastErrorCode, &outcomeEventID, &r.factOutcome, &factEvidenceSource,
			&payJobID, &payJobState, &payJobAttempt, &payJobMaxAttempts,
			&r.outboxJobID, &r.outboxJobState, &outboxStream, &outboxSequence, &opRef,
		); err != nil {
			t.Fatalf("scan payments_saga.sql: %v", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("payments_saga.sql rows: %v", err)
	}
	return out
}

func queryOutboxBacklogRO(t *testing.T, ctx context.Context, conn *pgx.Conn, query string) []outboxBacklogDiagRow {
	t.Helper()
	rows, err := conn.Query(ctx, query)
	if err != nil {
		t.Fatalf("outbox_backlog.sql: %v", err)
	}
	defer rows.Close()
	var out []outboxBacklogDiagRow
	for rows.Next() {
		var (
			r               outboxBacklogDiagRow
			attempt         int
			maxAttempts     int
			createdAt       time.Time
			scheduledAt     time.Time
			attemptedAt     *time.Time
			finalizedAt     *time.Time
			opRef           *string
			publishedStream *string
			publishedSeq    *string
			publishedDup    *string
			lastError       *string
		)
		if err := rows.Scan(
			&r.jobID, &r.eventID, &r.jobState, &attempt, &maxAttempts,
			&createdAt, &scheduledAt, &attemptedAt, &finalizedAt,
			&opRef, &publishedStream, &publishedSeq, &publishedDup, &lastError,
		); err != nil {
			t.Fatalf("scan outbox_backlog.sql: %v", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("outbox_backlog.sql rows: %v", err)
	}
	return out
}

func queryInventorySagaRO(t *testing.T, ctx context.Context, conn *pgx.Conn, query string) []inventorySagaDiagRow {
	t.Helper()
	rows, err := conn.Query(ctx, query)
	if err != nil {
		t.Fatalf("inventory_saga.sql: %v", err)
	}
	defer rows.Close()
	var out []inventorySagaDiagRow
	for rows.Next() {
		var (
			r         inventorySagaDiagRow
			createdAt time.Time
			heldFor   pgtype.Interval
		)
		if err := rows.Scan(
			&r.tenantID, &r.reservationID, &r.orderID, &r.sku,
			&r.quantity, &r.skuAvailable, &createdAt, &heldFor,
		); err != nil {
			t.Fatalf("scan inventory_saga.sql: %v", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("inventory_saga.sql rows: %v", err)
	}
	return out
}

func queryInboxDiagRO(t *testing.T, ctx context.Context, conn *pgx.Conn, stmts []string) ([]inboxSubDiagRow, int, []inboxQuarantineDiagRow) {
	t.Helper()
	if len(stmts) != 3 {
		t.Fatalf("expected 3 statements in inbox_diagnostics.sql, got %d", len(stmts))
	}

	subRows, err := conn.Query(ctx, stmts[0])
	if err != nil {
		t.Fatalf("inbox_diagnostics.sql stmt 0: %v", err)
	}
	var subs []inboxSubDiagRow
	for subRows.Next() {
		var (
			r                inboxSubDiagRow
			stream           string
			durable          string
			subjectFilter    string
			startSeq         int64
			earliestDeadline *time.Time
			completedAt      *time.Time
			durationMS       *int64
			passCount        int64
		)
		if err := subRows.Scan(
			&r.logicalConsumer, &r.streamGeneration, &stream, &durable, &subjectFilter,
			&startSeq, &r.throughSequence, &r.pendingCount, &earliestDeadline,
			&completedAt, &durationMS, &passCount,
		); err != nil {
			subRows.Close()
			t.Fatalf("scan inbox_subscription: %v", err)
		}
		subs = append(subs, r)
	}
	subRows.Close()
	if err := subRows.Err(); err != nil {
		t.Fatalf("inbox_subscription rows: %v", err)
	}

	gapRows, err := conn.Query(ctx, stmts[1])
	if err != nil {
		t.Fatalf("inbox_diagnostics.sql stmt 1: %v", err)
	}
	openGaps := 0
	for gapRows.Next() {
		openGaps++
	}
	gapRows.Close()
	if err := gapRows.Err(); err != nil {
		t.Fatalf("inbox_reconcile_gaps rows: %v", err)
	}

	qRows, err := conn.Query(ctx, stmts[2])
	if err != nil {
		t.Fatalf("inbox_diagnostics.sql stmt 2: %v", err)
	}
	var quarantine []inboxQuarantineDiagRow
	for qRows.Next() {
		var (
			r                inboxQuarantineDiagRow
			stream           string
			streamGen        string
			subject          string
			failureClass     string
			attemptCount     int64
			firstSeenAt      time.Time
			lastSeenAt       time.Time
			recoveryDeadline *time.Time
			redriveID        *string
			activeDecisionID *string
			activeAction     *string
			activeResult     *string
			activeRecordedAt *time.Time
		)
		if err := qRows.Scan(
			&r.quarantineID, &r.logicalConsumer, &stream, &streamGen, &r.streamSequence,
			&subject, &r.eventID, &failureClass, &r.failureCode, &attemptCount,
			&firstSeenAt, &lastSeenAt, &recoveryDeadline, &r.resolutionState, &redriveID,
			&activeDecisionID, &activeAction, &activeResult, &activeRecordedAt,
		); err != nil {
			qRows.Close()
			t.Fatalf("scan inbox_quarantine: %v", err)
		}
		quarantine = append(quarantine, r)
	}
	qRows.Close()
	if err := qRows.Err(); err != nil {
		t.Fatalf("inbox_quarantine rows: %v", err)
	}
	return subs, openGaps, quarantine
}

func TestInventoryPaymentsSagaDiagnosticSignalsAndRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 180*time.Second)
	defer cancel()

	e := newSagaEnv(t, ctx)
	tenant := uuid.Must(uuid.NewV7())
	buyer := stock.Actor{TenantID: tenant, PrincipalID: uuid.Must(uuid.NewV7())}

	if _, err := e.payAdmin.Exec(ctx, `
		CREATE ROLE payments_diag_ro LOGIN PASSWORD 'diag-pay-ro-pw';
		GRANT CONNECT ON DATABASE payments TO payments_diag_ro;
		GRANT USAGE ON SCHEMA app TO payments_diag_ro;
		GRANT SELECT (
			payment_id, tenant_id, reservation_id, order_id, status, dedupe_scope,
			dispatch_count, inquiry_count, uncertain_since, first_dispatched_at,
			last_dispatched_at, last_inquired_at, pay_by, provider_name,
			provider_charge_id, decline_code, evidence_source, outcome_event_id,
			last_error_code, river_job_id, created_at, finalized_at
		) ON app.payments TO payments_diag_ro;
		GRANT SELECT (event_id, payment_id, outcome, evidence_source, decided_at)
			ON app.payment_facts TO payments_diag_ro;
		GRANT SELECT (job_id, event_id) ON app.outbox_publication TO payments_diag_ro;
		GRANT SELECT (
			id, queue, kind, state, attempt, max_attempts, created_at,
			scheduled_at, attempted_at, finalized_at, metadata, errors, args
		) ON app.river_job TO payments_diag_ro;
	`); err != nil {
		t.Fatalf("provision payments_diag_ro: %v", err)
	}

	if _, err := e.invAdmin.Exec(ctx, `
		CREATE ROLE inventory_diag_ro LOGIN PASSWORD 'diag-inv-ro-pw';
		GRANT CONNECT ON DATABASE inventory TO inventory_diag_ro;
		GRANT USAGE ON SCHEMA app TO inventory_diag_ro;
		GRANT SELECT (tenant_id, sku, available) ON app.stock_item TO inventory_diag_ro;
		GRANT SELECT (tenant_id, reservation_id, order_id, sku, quantity, created_at)
			ON app.stock_reservation TO inventory_diag_ro;
		GRANT SELECT (tenant_id, reservation_id, outcome, reason, evidence_ref, decided_at)
			ON app.stock_reservation_decision TO inventory_diag_ro;
		GRANT SELECT ON app.inbox_subscription, app.inbox_reconcile_gaps, app.inbox_recovery
			TO inventory_diag_ro;
		GRANT SELECT (
			quarantine_id, logical_consumer, stream, stream_generation, stream_sequence,
			subject, payload_sha256, event_id, failure_class, failure_code,
			first_seen_at, last_seen_at, attempt_count, recovery_deadline,
			resolution_state, redrive_id
		) ON app.inbox_quarantine TO inventory_diag_ro;
	`); err != nil {
		t.Fatalf("provision inventory_diag_ro: %v", err)
	}

	payROCfg, err := pgx.ParseConfig(e.cluster.AdminDSN("payments"))
	if err != nil {
		t.Fatal(err)
	}
	payROCfg.User = "payments_diag_ro"
	payROCfg.Password = "diag-pay-ro-pw"
	payRO, err := pgx.ConnectConfig(ctx, payROCfg)
	if err != nil {
		t.Fatalf("connect payments_diag_ro: %v", err)
	}
	t.Cleanup(func() { _ = payRO.Close(context.Background()) })

	invROCfg, err := pgx.ParseConfig(e.cluster.AdminDSN("inventory"))
	if err != nil {
		t.Fatal(err)
	}
	invROCfg.User = "inventory_diag_ro"
	invROCfg.Password = "diag-inv-ro-pw"
	invRO, err := pgx.ConnectConfig(ctx, invROCfg)
	if err != nil {
		t.Fatalf("connect inventory_diag_ro: %v", err)
	}
	t.Cleanup(func() { _ = invRO.Close(context.Background()) })

	_, err = payRO.Exec(ctx, "SELECT payment_token FROM app.payments LIMIT 1")
	assertInsufficientPrivilege(t, err, "payments_diag_ro reading payment_token")
	_, err = payRO.Exec(ctx, "UPDATE app.payments SET status = 'declined'")
	assertInsufficientPrivilege(t, err, "payments_diag_ro writing app.payments")

	_, err = invRO.Exec(ctx, "SELECT principal_id FROM app.stock_reservation LIMIT 1")
	assertInsufficientPrivilege(t, err, "inventory_diag_ro reading stock_reservation.principal_id")
	_, err = invRO.Exec(ctx, "SELECT original_payload FROM app.inbox_quarantine LIMIT 1")
	assertInsufficientPrivilege(t, err, "inventory_diag_ro reading inbox_quarantine.original_payload")
	_, err = invRO.Exec(ctx, "UPDATE app.stock_item SET available = 999")
	assertInsufficientPrivilege(t, err, "inventory_diag_ro writing app.stock_item")

	paymentsSQL := readSagaDiagSQL(t, "docs/operations/sql/payments_saga.sql")
	outboxSQL := readSagaDiagSQL(t, "docs/operations/sql/outbox_backlog.sql")
	inventorySQL := readSagaDiagSQL(t, "docs/operations/sql/inventory_saga.sql")
	inboxStmts := splitDiagStatements(readSagaDiagSQL(t, "docs/operations/sql/inbox_diagnostics.sql"))

	assertAllDiagClear := func(tb *testing.T) {
		tb.Helper()
		if rows := queryPaymentsSagaRO(tb, ctx, payRO, paymentsSQL); len(rows) != 0 {
			tb.Fatalf("expected 0 open payments_saga rows, got %+v", rows)
		}
		if rows := queryOutboxBacklogRO(tb, ctx, payRO, outboxSQL); len(rows) != 0 {
			tb.Fatalf("expected 0 open outbox_backlog rows, got %+v", rows)
		}
		if rows := queryInventorySagaRO(tb, ctx, invRO, inventorySQL); len(rows) != 0 {
			tb.Fatalf("expected 0 held inventory_saga rows, got %+v", rows)
		}
		_, openGaps, openQ := queryInboxDiagRO(tb, ctx, invRO, inboxStmts)
		if openGaps != 0 || len(openQ) != 0 {
			tb.Fatalf("expected 0 open inbox gaps/quarantine, got gaps=%d quarantine=%+v", openGaps, openQ)
		}
	}

	t.Run("normal_completed_saga_has_zero_diagnostic_backlog", func(t *testing.T) {
		const sku = "DIAG-OK-1"
		e.seedStock(t, ctx, tenant, sku, 1)
		orderID := uuid.Must(uuid.NewV7())
		res, _, err := e.invStore.Reserve(ctx, buyer, stock.ReserveRequest{
			OrderID: orderID, SKU: sku, Quantity: 1, Key: uuid.Must(uuid.NewV7()),
		})
		if err != nil {
			t.Fatal(err)
		}
		payID := uuid.Must(uuid.NewV7()).String()
		if _, err := e.payInsert.Start(ctx, payenqueue.Spec{
			PaymentID:     payID,
			TenantID:      tenant.String(),
			PrincipalID:   buyer.PrincipalID.String(),
			ReservationID: res.ID.String(),
			OrderID:       orderID.String(),
			AmountMinor:   2500,
			Currency:      "USD",
			PaymentToken:  "tok_diag_ok",
			PayBy:         time.Now().UTC().Add(5 * time.Minute),
		}); err != nil {
			t.Fatal(err)
		}

		beforeDelivered := e.consumerDelivered(t, ctx)
		w := startProc(t, e.payWorkerBin, "-f", e.paymentsWorkerConfig(t, e.sim.Config()))
		relay := startProc(t, e.payRelayBin, "-f", e.paymentsRelayConfig(t))
		sub := startProc(t, e.invSubBin, "-f", e.inventorySubscriberConfig(t))
		e.waitCond(t, ctx, e.invAdmin, "SELECT EXISTS (SELECT FROM app.stock_reservation_decision WHERE tenant_id = $1 AND reservation_id = $2)", tenant, res.ID)
		e.waitConsumerIdle(t, ctx, beforeDelivered+1)
		w.stop(t, false)
		relay.stop(t, false)
		sub.stop(t, false)

		eventID := e.paymentOutcomeEventID(t, ctx, payID)
		e.assertDecision(t, ctx, tenant, res.ID, stock.OutcomeConfirmed, stock.ReasonPaymentSettled, eventID, "payment:"+payID+":"+eventID.String())
		e.assertStock(t, ctx, tenant, sku, 1, 0)
		assertAllDiagClear(t)
	})

	t.Run("accepted_payment_with_lost_reply_correlates_held_reservation_and_recovers", func(t *testing.T) {
		const sku = "DIAG-LOST-REPLY-1"
		e.seedStock(t, ctx, tenant, sku, 1)
		orderID := uuid.Must(uuid.NewV7())
		res, _, err := e.invStore.Reserve(ctx, buyer, stock.ReserveRequest{
			OrderID: orderID, SKU: sku, Quantity: 1, Key: uuid.Must(uuid.NewV7()),
		})
		if err != nil {
			t.Fatal(err)
		}

		payID := uuid.Must(uuid.NewV7()).String()
		payBy := time.Now().UTC().Add(1200 * time.Millisecond)
		e.sim.QueueCharge(payID, paymenttest.ChargeAction{DropAfterCommit: true})
		e.sim.QueueInquiry(payID, paymenttest.InquiryAction{Status: 503, ErrorCode: "gateway_down"})

		if _, err := e.payInsert.Start(ctx, payenqueue.Spec{
			PaymentID:     payID,
			TenantID:      tenant.String(),
			PrincipalID:   buyer.PrincipalID.String(),
			ReservationID: res.ID.String(),
			OrderID:       orderID.String(),
			AmountMinor:   4800,
			Currency:      "USD",
			PaymentToken:  "tok_diag_lost_reply",
			PayBy:         payBy,
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := e.payAdmin.Exec(ctx, "UPDATE app.river_job SET max_attempts = 2 WHERE queue = 'payments' AND args->>'payment_id' = $1", payID); err != nil {
			t.Fatal(err)
		}

		w1 := startProc(t, e.payWorkerBin, "-f", e.paymentsWorkerConfig(t, e.sim.Config()))
		e.waitCond(t, ctx, e.payAdmin, "SELECT status = 'uncertain' FROM app.payments WHERE payment_id = $1", payID)
		w1.stop(t, false)

		if wait := time.Until(payBy.Add(150 * time.Millisecond)); wait > 0 {
			time.Sleep(wait)
		}
		w2 := startProc(t, e.payWorkerBin, "-f", e.paymentsWorkerConfig(t, e.sim.Config()))
		e.waitCond(t, ctx, e.payAdmin, "SELECT status = 'needs_reconciliation' FROM app.payments WHERE payment_id = $1", payID)
		w2.stop(t, false)

		held := queryInventorySagaRO(t, ctx, invRO, inventorySQL)
		if len(held) != 1 || held[0].tenantID != tenant.String() || held[0].reservationID != res.ID.String() ||
			held[0].orderID != orderID.String() || held[0].skuAvailable != 0 {
			t.Fatalf("unexpected held inventory_saga rows: %+v", held)
		}
		openPay := queryPaymentsSagaRO(t, ctx, payRO, paymentsSQL)
		if len(openPay) != 1 || openPay[0].paymentID != payID || openPay[0].reservationID != res.ID.String() ||
			openPay[0].orderID != orderID.String() || openPay[0].status != "needs_reconciliation" ||
			!openPay[0].hadUncertain || openPay[0].factOutcome != nil || openPay[0].outboxJobID != nil {
			t.Fatalf("unexpected open payments_saga rows: %+v", openPay)
		}
		if outboxRows := queryOutboxBacklogRO(t, ctx, payRO, outboxSQL); len(outboxRows) != 0 {
			t.Fatalf("expected 0 outbox_backlog rows before payment settles, got %+v", outboxRows)
		}

		inspected := e.runPaymentRecover(t, ctx, payrecover.Approval{
			ID:        uuid.Must(uuid.NewV7()).String(),
			PaymentID: payID,
			Action:    payrecover.ActionInspect,
			Actor:     "ops-diag",
			Reason:    "inspect uncertain payment holding stock reservation",
		})
		if !inspected.HadUncertain || inspected.Status != "needs_reconciliation" {
			t.Fatalf("unexpected payment-recover inspect report: %+v", inspected)
		}

		charges, err := e.sim.ChargesForReference(ctx, payID)
		if err != nil || len(charges) != 1 || charges[0].Status != "succeeded" {
			t.Fatalf("expected 1 provider succeeded charge, got %+v err=%v", charges, err)
		}

		unsafePath := writeJSONConfig(t, "unsafe-decline.json", payrecover.Approval{
			ID:                    uuid.Must(uuid.NewV7()).String(),
			PaymentID:             payID,
			Action:                payrecover.ActionConfirmDeclined,
			Actor:                 "ops-diag",
			Reason:                "wrongly try to decline a provider-succeeded payment",
			EvidenceRef:           "inc-diag-unsafe",
			ExpectedStatus:        inspected.Status,
			ExpectedDispatchCount: inspected.DispatchCount,
			ExpectedInquiryCount:  inspected.InquiryCount,
			ExpectedJobState:      inspected.JobState,
			ExpectedJobAttempt:    inspected.JobAttempt,
			ProviderName:          "simpay",
			ProviderChargeID:      charges[0].ID,
			DeclineCode:           "card_declined",
			RequireProviderCheck:  true,
		})
		unsafeCfg := writeJSONConfig(t, "unsafe-recover.json", map[string]any{
			"Postgres":                 e.cluster.Config("payments_worker"),
			"Operator":                 "ops-diag",
			"ApprovalFile":             unsafePath,
			"Provider":                 e.sim.Config(),
			"OperatorProvider":         e.sim.OperatorConfig(),
			"DispatchSettleWaitMillis": 10,
		})
		if out, err := exec.CommandContext(ctx, e.payRecoverBin, "-f", unsafeCfg).CombinedOutput(); err == nil {
			t.Fatalf("unsafe confirm_declined against provider-succeeded charge unexpectedly succeeded:\n%s", out)
		}

		confirmed := e.runPaymentRecover(t, ctx, payrecover.Approval{
			ID:                    uuid.Must(uuid.NewV7()).String(),
			PaymentID:             payID,
			Action:                payrecover.ActionConfirmSucceeded,
			Actor:                 "ops-diag",
			Reason:                "provider verified settled charge after lost reply",
			EvidenceRef:           "inc-diag-01",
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

		pendingOutbox := queryOutboxBacklogRO(t, ctx, payRO, outboxSQL)
		if len(pendingOutbox) != 1 || pendingOutbox[0].eventID != confirmed.OutcomeEventID || pendingOutbox[0].jobState == "completed" {
			t.Fatalf("expected 1 uncompleted outbox_backlog row before relay starts, got %+v", pendingOutbox)
		}

		beforeDelivered := e.consumerDelivered(t, ctx)
		relay := startProc(t, e.payRelayBin, "-f", e.paymentsRelayConfig(t))
		sub := startProc(t, e.invSubBin, "-f", e.inventorySubscriberConfig(t))
		e.waitCond(t, ctx, e.invAdmin, "SELECT EXISTS (SELECT FROM app.stock_reservation_decision WHERE tenant_id = $1 AND reservation_id = $2)", tenant, res.ID)
		e.waitConsumerIdle(t, ctx, beforeDelivered+1)
		relay.stop(t, false)
		sub.stop(t, false)

		eventID := uuid.MustParse(confirmed.OutcomeEventID)
		e.assertSimulatorExact(t, ctx, res.ID, 1, 3, 1)
		e.assertDecision(t, ctx, tenant, res.ID, stock.OutcomeConfirmed, stock.ReasonPaymentSettled, eventID, "payment:"+payID+":"+eventID.String())
		e.assertStock(t, ctx, tenant, sku, 1, 0)
		assertAllDiagClear(t)
	})

	t.Run("declined_payment_with_missed_compensation_located_reconciled_and_redriven", func(t *testing.T) {
		const sku = "DIAG-MISSED-COMP-1"
		e.seedStock(t, ctx, tenant, sku, 1)
		orderID := uuid.Must(uuid.NewV7())
		res, _, err := e.invStore.Reserve(ctx, buyer, stock.ReserveRequest{
			OrderID: orderID, SKU: sku, Quantity: 1, Key: uuid.Must(uuid.NewV7()),
		})
		if err != nil {
			t.Fatal(err)
		}

		payID := uuid.Must(uuid.NewV7()).String()
		e.sim.QueueCharge(payID, paymenttest.ChargeAction{DeclineCode: "insufficient_funds"})
		if _, err := e.payInsert.Start(ctx, payenqueue.Spec{
			PaymentID:     payID,
			TenantID:      tenant.String(),
			PrincipalID:   buyer.PrincipalID.String(),
			ReservationID: res.ID.String(),
			OrderID:       orderID.String(),
			AmountMinor:   2100,
			Currency:      "USD",
			PaymentToken:  "tok_diag_declined",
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
		)`, payID)
		w.stop(t, false)
		relay.stop(t, false)

		eventID := e.paymentOutcomeEventID(t, ctx, payID)

		if rows := queryPaymentsSagaRO(t, ctx, payRO, paymentsSQL); len(rows) != 0 {
			t.Fatalf("expected 0 open payments_saga rows after decline published, got %+v", rows)
		}
		if rows := queryOutboxBacklogRO(t, ctx, payRO, outboxSQL); len(rows) != 0 {
			t.Fatalf("expected 0 open outbox_backlog rows after decline published, got %+v", rows)
		}
		held := queryInventorySagaRO(t, ctx, invRO, inventorySQL)
		if len(held) != 1 || held[0].reservationID != res.ID.String() || held[0].skuAvailable != 0 {
			t.Fatalf("expected 1 held reservation waiting for missed compensation, got %+v", held)
		}

		recCfgPath := writeJSONConfig(t, "reconcile-diag.json", map[string]any{
			"Postgres":        e.cluster.Config("inventory_worker"),
			"JetStream":       e.brk.Config(broker.Recovery),
			"LogicalConsumer": subscriber.LogicalConsumer,
			"Durable":         subscriber.DefaultDurable,
			"Generation":      "g1",
		})
		recOut, err := exec.CommandContext(ctx, e.invReconcileBin, "-f", recCfgPath, "-init", "-start", "1", "-window", "0s").CombinedOutput()
		if err != nil {
			t.Fatalf("inventory-inbox-reconcile failed: %v\n%s", err, recOut)
		}
		var recRep reconcile.Report
		if err := json.Unmarshal(recOut, &recRep); err != nil {
			t.Fatalf("parse reconcile report: %v\n%s", err, recOut)
		}
		if recRep.Captured != 1 || recRep.OpenRanges != 0 {
			t.Fatalf("expected reconcile to capture 1 missed compensation with 0 open ranges, got %+v", recRep)
		}

		subs, openGaps, openQ := queryInboxDiagRO(t, ctx, invRO, inboxStmts)
		if len(subs) != 1 || subs[0].logicalConsumer != subscriber.LogicalConsumer || subs[0].throughSequence < 3 || subs[0].pendingCount != 0 {
			t.Fatalf("unexpected inbox_subscription diagnostic rows: %+v", subs)
		}
		if openGaps != 0 {
			t.Fatalf("expected 0 open reconcile gaps, got %d", openGaps)
		}
		if len(openQ) != 1 || openQ[0].failureCode != "missing" || openQ[0].resolutionState != string(redrive.StateInvestigating) ||
			openQ[0].eventID == nil || *openQ[0].eventID != eventID.String() {
			t.Fatalf("unexpected open inbox_quarantine diagnostic rows: %+v", openQ)
		}
		caseID := openQ[0].quarantineID

		inspectCfg := writeJSONConfig(t, "redrive-inspect.json", map[string]any{
			"Postgres": e.cluster.Config("inventory_worker"),
			"Approval": redrive.Approval{
				ID: uuid.Must(uuid.NewV7()).String(), Actor: "ops-diag", Consumer: subscriber.LogicalConsumer,
				CaseID: caseID, Action: redrive.ActionInspect, Reason: "inspect missed payment decline compensation",
			},
		})
		inspectOut, err := exec.CommandContext(ctx, e.invRedriveBin, "-f", inspectCfg).CombinedOutput()
		if err != nil {
			t.Fatalf("inventory-inbox-redrive inspect failed: %v\n%s", err, inspectOut)
		}
		var inspectRep redrive.Report
		if err := json.Unmarshal(inspectOut, &inspectRep); err != nil {
			t.Fatalf("parse redrive inspect report: %v\n%s", err, inspectOut)
		}
		if inspectRep.CaseID != caseID || inspectRep.State != redrive.StateInvestigating {
			t.Fatalf("unexpected redrive inspect report: %+v", inspectRep)
		}

		redriveCfg := writeJSONConfig(t, "redrive-apply.json", map[string]any{
			"Postgres": e.cluster.Config("inventory_worker"),
			"Approval": redrive.Approval{
				ID: uuid.Must(uuid.NewV7()).String(), Actor: "ops-diag", Consumer: subscriber.LogicalConsumer,
				CaseID: caseID, Action: redrive.ActionRedrive, Reason: "apply missed payment decline compensation", Budget: 1,
			},
		})
		redriveOut, err := exec.CommandContext(ctx, e.invRedriveBin, "-f", redriveCfg).CombinedOutput()
		if err != nil {
			t.Fatalf("inventory-inbox-redrive failed: %v\n%s", err, redriveOut)
		}
		var redriveRep redrive.Report
		if err := json.Unmarshal(redriveOut, &redriveRep); err != nil {
			t.Fatalf("parse redrive report: %v\n%s", err, redriveOut)
		}
		if redriveRep.State != redrive.StateResolvedRedriven || redriveRep.Starts != 1 {
			t.Fatalf("unexpected redrive report: %+v", redriveRep)
		}

		e.assertInboxRow(t, ctx, eventID, res.ID)
		e.assertDecision(t, ctx, tenant, res.ID, stock.OutcomeReleased, stock.ReasonPaymentDeclined, eventID, "payment:"+payID+":"+eventID.String())
		e.assertStock(t, ctx, tenant, sku, 1, 1)
		assertAllDiagClear(t)
	})
}
