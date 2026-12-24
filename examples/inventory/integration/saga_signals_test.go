//go:build integration

package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"os/exec"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/examples/inventory/events/subscriber"
	"example.com/backend/examples/inventory/internal/stock"
	payenqueue "example.com/backend/examples/payments/enqueue"
	payrecover "example.com/backend/examples/payments/recover"
	"example.com/backend/internal/platform/inbox/reconcile"
	"example.com/backend/internal/platform/inbox/redrive"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/paymenttest"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestInventoryPaymentsSagaDiagnosticSignalsAndRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 180*time.Second)
	defer cancel()

	e := newSagaEnv(t, ctx)
	tenant := uuid.Must(uuid.NewV7())
	buyer := stock.Actor{TenantID: tenant, PrincipalID: uuid.Must(uuid.NewV7())}
	payRO := pgtest.DiagnosticReader(t, e.payAdmin, "payments_saga.sql", "outbox_payments.sql")
	invRO := pgtest.DiagnosticReader(t, e.invAdmin, "inventory_saga.sql", "inbox_diagnostics.sql")

	assertDenied := func(conn *pgx.Conn, queries ...string) {
		t.Helper()
		for _, query := range queries {
			_, err := conn.Exec(ctx, query)
			pgErr, ok := errors.AsType[*pgconn.PgError](err)
			if !ok || pgErr.Code != pgerrcode.InsufficientPrivilege {
				t.Fatalf("expected insufficient_privilege for %q, got %v", query, err)
			}
		}
	}
	assertDenied(payRO,
		"SELECT payment_token FROM app.payments",
		"SELECT args FROM app.river_job",
		"SELECT errors FROM app.river_job",
		"SELECT reason FROM app.payment_recovery",
		"UPDATE app.payments SET status = 'declined'",
	)
	assertDenied(invRO,
		"SELECT principal_id FROM app.stock_reservation",
		"SELECT request_key FROM app.stock_reservation_decision",
		"SELECT evidence_ref FROM app.stock_reservation_decision",
		"SELECT original_payload FROM app.inbox_quarantine",
		"SELECT reason FROM app.inbox_recovery",
		"UPDATE app.stock_item SET available = 999",
	)

	assertSignal := func(t *testing.T, conn *pgx.Conn, query string, args ...any) {
		t.Helper()
		var ok bool
		if err := conn.QueryRow(ctx, query, args...).Scan(&ok); err != nil || !ok {
			t.Fatalf("diagnostic expectation failed for %v: %s (%v)", args, query, err)
		}
	}
	reserve := func(t *testing.T, sku string) stock.Reservation {
		t.Helper()
		e.seedStock(t, ctx, tenant, sku, 1)
		res, _, err := e.invStore.Reserve(ctx, buyer, stock.ReserveRequest{
			OrderID: uuid.Must(uuid.NewV7()), SKU: sku, Quantity: 1, Key: uuid.Must(uuid.NewV7()),
		})
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	start := func(t *testing.T, res stock.Reservation, payBy time.Time) string {
		t.Helper()
		payID := uuid.Must(uuid.NewV7()).String()
		if _, err := e.payInsert.Start(ctx, payenqueue.Spec{
			PaymentID: payID, TenantID: tenant.String(), PrincipalID: buyer.PrincipalID.String(),
			ReservationID: res.ID.String(), OrderID: res.OrderID.String(), AmountMinor: 2500,
			Currency: "USD", PaymentToken: "tok_diag_private", PayBy: payBy,
		}); err != nil {
			t.Fatal(err)
		}
		return payID
	}
	runWorker := func(t *testing.T, payID, status string) {
		t.Helper()
		w := startProc(t, e.payWorkerBin, "-f", e.paymentsWorkerConfig(t, e.sim.Config()))
		e.waitCond(t, ctx, payRO, "SELECT status = $2 FROM diagnostics.payments_saga WHERE payment_id = $1", payID, status)
		w.stop(t, false)
	}
	inspect := func(t *testing.T, res stock.Reservation, payID string) payrecover.Report {
		t.Helper()
		report := e.runPaymentRecover(t, ctx, payrecover.Approval{
			ID: uuid.Must(uuid.NewV7()).String(), PaymentID: payID, Action: payrecover.ActionInspect,
			Actor: "ops-diag", Reason: "inspect payment holding stock reservation",
		})
		assertSignal(t, payRO, `SELECT payment_id = $4 AND status = $5 AND dispatch_count = $6 AND inquiry_count = $7
			AND uncertain_since IS NOT DISTINCT FROM $8 AND (payment_job_id IS NULL OR payment_job_state = $9)
			AND strpos(to_jsonb(p)::text, 'tok_diag_private') = 0
			AND NOT (to_jsonb(p) ?| ARRAY['principal_id', 'provider_charge_id', 'last_error_code', 'args', 'errors'])
			FROM diagnostics.payments_saga p WHERE tenant_id = $1 AND reservation_id = $2 AND order_id = $3`,
			tenant, res.ID, res.OrderID, payID, report.Status, report.DispatchCount, report.InquiryCount, report.UncertainSince, report.JobState)
		return report
	}
	assertHeld := func(t *testing.T, res stock.Reservation) {
		t.Helper()
		assertSignal(t, invRO, `SELECT decision_outcome IS NULL AND decision_event_id IS NULL
			AND sku = $4 AND quantity = 1 AND sku_available = 0 AND held_for IS NOT NULL
			FROM diagnostics.inventory_saga WHERE tenant_id = $1 AND reservation_id = $2 AND order_id = $3`,
			tenant, res.ID, res.OrderID, res.SKU)
	}
	assertUnsettled := func(t *testing.T, res stock.Reservation) {
		t.Helper()
		assertHeld(t, res)
		assertSignal(t, payRO, `SELECT outcome_event_id IS NULL AND fact_event_id IS NULL AND outbox_job_id IS NULL
			FROM diagnostics.payments_saga WHERE tenant_id = $1 AND reservation_id = $2 AND order_id = $3`,
			tenant, res.ID, res.OrderID)
	}
	assertPendingPublication := func(t *testing.T, res stock.Reservation, eventID string) {
		t.Helper()
		assertHeld(t, res)
		assertSignal(t, payRO, `SELECT p.fact_outcome = 'succeeded' AND p.fact_event_id = $4 AND p.outcome_event_id = $4
			AND p.outbox_job_state = 'available' AND p.outbox_sequence IS NULL AND b.job_state = 'available'
			FROM diagnostics.payments_saga p JOIN diagnostics.outbox_payments b
			  ON b.event_id = p.fact_event_id AND b.job_id = p.outbox_job_id
			WHERE p.tenant_id = $1 AND p.reservation_id = $2 AND p.order_id = $3`, tenant, res.ID, res.OrderID, eventID)
	}
	published := func(t *testing.T, res stock.Reservation, payID, outcome string) (uuid.UUID, int64) {
		t.Helper()
		var eventID uuid.UUID
		var seq int64
		err := payRO.QueryRow(ctx, `SELECT fact_event_id, outbox_sequence::bigint FROM diagnostics.payments_saga
			WHERE tenant_id = $1 AND reservation_id = $2 AND order_id = $3 AND payment_id = $4
			  AND status = $5 AND fact_outcome = $5 AND fact_event_id = outcome_event_id
			  AND outbox_job_state = 'completed' AND outbox_stream = 'PAYMENTS'`,
			tenant, res.ID, res.OrderID, payID, outcome).Scan(&eventID, &seq)
		if err != nil || eventID == uuid.Nil || seq <= 0 {
			t.Fatalf("no confirmed %s publication for payment %s: event=%s seq=%d err=%v", outcome, payID, eventID, seq, err)
		}
		assertSignal(t, payRO, "SELECT NOT EXISTS (SELECT FROM diagnostics.outbox_payments WHERE event_id = $1)", eventID)
		return eventID, seq
	}
	assertApplied := func(t *testing.T, res stock.Reservation, eventID uuid.UUID, seq int64, outcome stock.Outcome, reason stock.Reason, available int) {
		t.Helper()
		assertSignal(t, invRO, `SELECT r.decision_event_id = $4 AND r.decision_outcome = $5 AND r.decision_reason = $6
			AND r.sku_available = $7 AND r.quantity = 1 AND r.held_for IS NULL
			AND NOT (to_jsonb(r) ?| ARRAY['principal_id', 'request_key', 'evidence_ref'])
			AND i.stream = 'PAYMENTS' AND i.stream_generation = 'g1' AND i.stream_sequence = $8
			FROM diagnostics.inventory_saga r JOIN diagnostics.inbox_receipts i
			  ON i.event_id = r.decision_event_id AND i.logical_consumer = 'inventory.payment_outcome'
			WHERE r.tenant_id = $1 AND r.reservation_id = $2 AND r.order_id = $3`,
			tenant, res.ID, res.OrderID, eventID, string(outcome), string(reason), available, seq)
		assertSignal(t, invRO, `SELECT NOT EXISTS (SELECT FROM diagnostics.inbox_quarantine WHERE logical_consumer = $1 AND event_id = $2)
			AND NOT EXISTS (SELECT FROM diagnostics.inbox_reconcile_gaps WHERE logical_consumer = $1 AND stream_generation = 'g1')`,
			subscriber.LogicalConsumer, eventID)
	}
	deliverSuccess := func(t *testing.T, res stock.Reservation, payID string) {
		t.Helper()
		beforeDelivered := e.consumerDelivered(t, ctx)
		relay := startProc(t, e.payRelayBin, "-f", e.paymentsRelayConfig(t))
		sub := startProc(t, e.invSubBin, "-f", e.inventorySubscriberConfig(t))
		e.waitCond(t, ctx, invRO, "SELECT decision_outcome IS NOT NULL FROM diagnostics.inventory_saga WHERE tenant_id = $1 AND reservation_id = $2 AND order_id = $3", tenant, res.ID, res.OrderID)
		e.waitCond(t, ctx, payRO, "SELECT outbox_job_state = 'completed' FROM diagnostics.payments_saga WHERE payment_id = $1", payID)
		e.waitConsumerIdle(t, ctx, beforeDelivered+1)
		relay.stop(t, false)
		sub.stop(t, false)
		eventID, seq := published(t, res, payID, "succeeded")
		assertApplied(t, res, eventID, seq, stock.OutcomeConfirmed, stock.ReasonPaymentSettled, 0)
	}

	t.Run("normal_completed_saga_has_zero_diagnostic_backlog", func(t *testing.T) {
		res := reserve(t, "DIAG-OK-1")
		assertHeld(t, res)
		assertSignal(t, payRO, `SELECT NOT EXISTS (SELECT FROM diagnostics.payments_saga
			WHERE tenant_id = $1 AND reservation_id = $2 AND order_id = $3)`, tenant, res.ID, res.OrderID)

		payID := start(t, res, time.Now().Add(5*time.Minute))
		assertUnsettled(t, res)
		if report := inspect(t, res, payID); report.Status != "pending" || report.HadUncertain || report.DispatchCount != 0 {
			t.Fatalf("unexpected pending payment: %+v", report)
		}
		runWorker(t, payID, "succeeded")
		report := inspect(t, res, payID)
		if report.HadUncertain || report.OutcomeEventID == "" {
			t.Fatalf("unexpected direct success: %+v", report)
		}
		assertPendingPublication(t, res, report.OutcomeEventID)
		deliverSuccess(t, res, payID)
		e.assertSimulatorExact(t, ctx, res.ID, 1, 0, 1)

		if _, err := e.payAdmin.Exec(ctx, `DELETE FROM app.river_job WHERE state = 'completed' AND id = (
			SELECT job_id FROM app.outbox_publication WHERE event_id = $1)`, report.OutcomeEventID); err != nil {
			t.Fatal(err)
		}
		assertSignal(t, payRO, `SELECT fact_outcome = 'succeeded' AND outbox_job_id IS NOT NULL
			AND outbox_job_state IS NULL AND outbox_stream IS NULL AND outbox_sequence IS NULL
			FROM diagnostics.payments_saga WHERE fact_event_id = $1`, report.OutcomeEventID)
	})

	t.Run("exhausted_429_allows_retry_pre_dispatch", func(t *testing.T) {
		res := reserve(t, "DIAG-429-1")
		payID := start(t, res, time.Now().Add(5*time.Minute))
		e.sim.QueueCharge(payID, paymenttest.ChargeAction{Status: 429})
		if _, err := e.payAdmin.Exec(ctx, "UPDATE app.river_job SET max_attempts = 1 WHERE queue = 'payments' AND args->>'payment_id' = $1", payID); err != nil {
			t.Fatal(err)
		}
		runWorker(t, payID, "retryable")
		assertUnsettled(t, res)
		report := inspect(t, res, payID)
		if report.JobState != "discarded" || report.LastErrorCode != "payment_rate_limited" ||
			report.HadUncertain || report.DispatchCount != 1 || report.InquiryCount != 0 {
			t.Fatalf("unexpected exhausted 429: %+v", report)
		}
		e.assertSimulatorExact(t, ctx, res.ID, 1, 0, 0)
		retried := e.runPaymentRecover(t, ctx, payrecover.Approval{
			ID: uuid.Must(uuid.NewV7()).String(), PaymentID: payID, Action: payrecover.ActionRetryPreDispatch,
			Actor: "ops-diag", Reason: "provider rate limit lifted", Budget: 1,
			ExpectedStatus: report.Status, ExpectedDispatchCount: report.DispatchCount, ExpectedInquiryCount: report.InquiryCount,
			ExpectedJobState: report.JobState, ExpectedJobAttempt: report.JobAttempt,
		})
		if retried.JobState != "available" || retried.OperatorRequeues != 1 {
			t.Fatalf("unexpected retry_pre_dispatch: %+v", retried)
		}
		runWorker(t, payID, "succeeded")
		deliverSuccess(t, res, payID)
		e.assertSimulatorExact(t, ctx, res.ID, 2, 0, 1)
	})

	t.Run("direct_processing_needs_inquiry_without_prior_uncertainty", func(t *testing.T) {
		res := reserve(t, "DIAG-PROCESSING-1")
		payID := start(t, res, time.Now().Add(5*time.Minute))
		e.sim.QueueCharge(payID, paymenttest.ChargeAction{Processing: true})
		runWorker(t, payID, "processing")
		assertUnsettled(t, res)
		report := inspect(t, res, payID)
		if report.ProviderChargeID == "" || report.HadUncertain || report.UncertainSince != nil || report.InquiryCount != 0 {
			t.Fatalf("unexpected direct processing: %+v", report)
		}
		e.assertSimulatorExact(t, ctx, res.ID, 1, 0, 0)
		if err := e.sim.SettleCharge(ctx, report.ProviderChargeID, "succeeded", ""); err != nil {
			t.Fatal(err)
		}
		runWorker(t, payID, "succeeded")
		deliverSuccess(t, res, payID)
		e.assertSimulatorExact(t, ctx, res.ID, 1, 1, 1)
	})

	t.Run("accepted_payment_with_lost_reply_correlates_held_reservation_and_recovers", func(t *testing.T) {
		res := reserve(t, "DIAG-LOST-REPLY-1")
		payBy := time.Now().Add(1200 * time.Millisecond)
		payID := start(t, res, payBy)
		e.sim.QueueCharge(payID, paymenttest.ChargeAction{DropAfterCommit: true})
		e.sim.QueueInquiry(payID, paymenttest.InquiryAction{Status: 503, ErrorCode: "gateway_down"})
		if _, err := e.payAdmin.Exec(ctx, "UPDATE app.river_job SET max_attempts = 2 WHERE queue = 'payments' AND args->>'payment_id' = $1", payID); err != nil {
			t.Fatal(err)
		}

		runWorker(t, payID, "uncertain")
		assertUnsettled(t, res)
		if report := inspect(t, res, payID); !report.HadUncertain || report.UncertainSince == nil {
			t.Fatalf("unexpected lost reply: %+v", report)
		}
		if wait := time.Until(payBy.Add(150 * time.Millisecond)); wait > 0 {
			time.Sleep(wait)
		}
		runWorker(t, payID, "needs_reconciliation")
		assertUnsettled(t, res)
		inspected := inspect(t, res, payID)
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

		assertPendingPublication(t, res, confirmed.OutcomeEventID)
		deliverSuccess(t, res, payID)
		e.assertSimulatorExact(t, ctx, res.ID, 1, 3, 1)
	})

	t.Run("declined_payment_with_missed_compensation_located_reconciled_and_redriven", func(t *testing.T) {
		res := reserve(t, "DIAG-MISSED-COMP-1")
		payID := start(t, res, time.Now().Add(5*time.Minute))
		e.sim.QueueCharge(payID, paymenttest.ChargeAction{DeclineCode: "insufficient_funds"})
		runWorker(t, payID, "declined")
		relay := startProc(t, e.payRelayBin, "-f", e.paymentsRelayConfig(t))
		e.waitCond(t, ctx, payRO, "SELECT outbox_job_state = 'completed' FROM diagnostics.payments_saga WHERE payment_id = $1", payID)
		relay.stop(t, false)

		eventID, seq := published(t, res, payID, "declined")
		assertHeld(t, res)
		assertSignal(t, invRO, `SELECT NOT EXISTS (SELECT FROM diagnostics.inbox_receipts
			WHERE logical_consumer = $1 AND event_id = $2)`, subscriber.LogicalConsumer, eventID)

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

		var caseID string
		err = invRO.QueryRow(ctx, `SELECT q.quarantine_id FROM diagnostics.inbox_quarantine q
			JOIN diagnostics.inbox_subscription s USING (logical_consumer, stream_generation, stream)
			WHERE q.logical_consumer = $1 AND q.stream = 'PAYMENTS' AND q.stream_generation = 'g1'
			  AND q.event_id = $2 AND q.stream_sequence = $3 AND q.failure_code = 'missing' AND q.resolution_state = $4
			  AND NOT (to_jsonb(q) ?| ARRAY['original_headers', 'original_payload', 'actor', 'reason'])
			  AND s.through_sequence >= q.stream_sequence AND s.pending_count = 0`,
			subscriber.LogicalConsumer, eventID, seq, string(redrive.StateInvestigating)).Scan(&caseID)
		if err != nil {
			t.Fatalf("missing reconciled case for %s at PAYMENTS/g1/%d: %v", eventID, seq, err)
		}
		assertHeld(t, res)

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

		assertApplied(t, res, eventID, seq, stock.OutcomeReleased, stock.ReasonPaymentDeclined, 1)
	})
}
