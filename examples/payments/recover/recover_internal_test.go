package payrecover

import (
	"context"
	"testing"
	"time"

	"example.com/backend/examples/payments/provider"
)

type stubRecoverProvider struct {
	caps provider.Capabilities
}

func (s stubRecoverProvider) Capabilities() provider.Capabilities { return s.caps }

func (stubRecoverProvider) PrepareCharge(provider.ChargeRequest) (provider.OutboundCharge, error) {
	return provider.OutboundCharge{}, nil
}

func (stubRecoverProvider) Inquire(context.Context, string, string) (provider.InquiryResult, error) {
	return provider.InquiryResult{}, nil
}

func TestSameDecisionComparesAllFieldsAndVerificationMode(t *testing.T) {
	t.Parallel()

	base := Approval{
		ID:                    "10000000-0000-7000-8000-0000000000aa",
		PaymentID:             "20000000-0000-7000-8000-0000000000bb",
		Action:                ActionConfirmDeclined,
		Actor:                 "ops-pay",
		Reason:                "confirmed decline",
		DependentOutcome:      "released reservation",
		EvidenceRef:           "inc-101",
		ExpectedStatus:        string(statusNeedsReconciliation),
		ExpectedDispatchCount: 1,
		ExpectedInquiryCount:  2,
		ExpectedJobState:      "cancelled",
		ExpectedJobAttempt:    3,
		ProviderName:          "simpay",
		ProviderChargeID:      "chg_01",
		DeclineCode:           "insufficient_funds",
		RequireProviderCheck:  true,
	}

	recorded := recordedDecision{
		PaymentID:          "20000000-0000-7000-8000-0000000000bb",
		Action:             ActionConfirmDeclined,
		Actor:              "ops-pay",
		Reason:             "confirmed decline",
		DependentOutcome:   "released reservation",
		EvidenceRef:        "inc-101",
		RiskAcknowledged:   false,
		PriorStatus:        string(statusNeedsReconciliation),
		PriorJobState:      "cancelled",
		PriorDispatchCount: 1,
		PriorInquiryCount:  2,
		PriorJobAttempt:    3,
		ProviderName:       "simpay",
		ProviderChargeID:   "chg_01",
		DeclineCode:        "insufficient_funds",
		VerificationMode:   VerificationProviderRetrieved,
	}
	if !sameDecision(recorded, base) {
		t.Fatal("exact recorded decision failed to match")
	}

	mutations := []struct {
		name   string
		mutate func(*recordedDecision)
	}{
		{"payment_id", func(r *recordedDecision) { r.PaymentID = "30000000-0000-7000-8000-0000000000cc" }},
		{"action", func(r *recordedDecision) { r.Action = ActionConfirmSucceeded }},
		{"actor", func(r *recordedDecision) { r.Actor = "ops-other" }},
		{"reason", func(r *recordedDecision) { r.Reason = "other reason" }},
		{"dependent_outcome", func(r *recordedDecision) { r.DependentOutcome = "different" }},
		{"evidence_ref", func(r *recordedDecision) { r.EvidenceRef = "inc-202" }},
		{"risk_acknowledged", func(r *recordedDecision) { r.RiskAcknowledged = true }},
		{"prior_status", func(r *recordedDecision) { r.PriorStatus = string(statusUncertain) }},
		{"prior_job_state", func(r *recordedDecision) { r.PriorJobState = "discarded" }},
		{"prior_dispatch_count", func(r *recordedDecision) { r.PriorDispatchCount = 2 }},
		{"prior_inquiry_count", func(r *recordedDecision) { r.PriorInquiryCount = 3 }},
		{"prior_job_attempt", func(r *recordedDecision) { r.PriorJobAttempt = 4 }},
		{"provider_name", func(r *recordedDecision) { r.ProviderName = "other" }},
		{"provider_charge_id", func(r *recordedDecision) { r.ProviderChargeID = "chg_02" }},
		{"decline_code", func(r *recordedDecision) { r.DeclineCode = "card_expired" }},
		{"verification_mode", func(r *recordedDecision) { r.VerificationMode = VerificationOperatorAsserted }},
	}
	for _, tc := range mutations {
		t.Run("mismatch_"+tc.name, func(t *testing.T) {
			t.Parallel()
			alt := recorded
			tc.mutate(&alt)
			if sameDecision(alt, base) {
				t.Fatalf("sameDecision matched after mutating %s", tc.name)
			}
		})
	}

	assertedApproval := Approval{
		ID:                    base.ID,
		PaymentID:             base.PaymentID,
		Action:                ActionConfirmSucceeded,
		Actor:                 base.Actor,
		Reason:                "operator confirmed settlement",
		DependentOutcome:      "kept reservation",
		EvidenceRef:           "inc-102",
		RiskAcknowledged:      true,
		ExpectedStatus:        string(statusNeedsReconciliation),
		ExpectedDispatchCount: 1,
		ExpectedJobState:      "cancelled",
		ProviderName:          "simpay",
		ProviderChargeID:      "chg_01",
		RequireProviderCheck:  false,
	}
	assertedRecorded := recordedDecision{
		PaymentID:          "20000000-0000-7000-8000-0000000000bb",
		Action:             ActionConfirmSucceeded,
		Actor:              "ops-pay",
		Reason:             "operator confirmed settlement",
		DependentOutcome:   "kept reservation",
		EvidenceRef:        "inc-102",
		RiskAcknowledged:   true,
		PriorStatus:        string(statusNeedsReconciliation),
		PriorJobState:      "cancelled",
		PriorDispatchCount: 1,
		ProviderName:       "simpay",
		ProviderChargeID:   "chg_01",
		VerificationMode:   VerificationOperatorAsserted,
	}
	if !sameDecision(assertedRecorded, assertedApproval) {
		t.Fatal("sameDecision failed to match operator-asserted confirmation")
	}
	assertedRecorded.VerificationMode = VerificationProviderRetrieved
	if sameDecision(assertedRecorded, assertedApproval) {
		t.Fatal("sameDecision matched operator-asserted confirmation with provider-retrieved mode")
	}

	requeueApproval := Approval{
		ID:                    base.ID,
		PaymentID:             base.PaymentID,
		Action:                ActionRequeueInquiry,
		Actor:                 base.Actor,
		Reason:                "retry inquiry",
		ExpectedStatus:        string(statusUncertain),
		ExpectedDispatchCount: 1,
		ExpectedJobState:      "cancelled",
		Budget:                1,
	}
	requeueRecorded := recordedDecision{
		PaymentID:          "20000000-0000-7000-8000-0000000000bb",
		Action:             ActionRequeueInquiry,
		Actor:              "ops-pay",
		Reason:             "retry inquiry",
		PriorStatus:        string(statusUncertain),
		PriorJobState:      "cancelled",
		PriorDispatchCount: 1,
		VerificationMode:   VerificationNone,
	}
	if !sameDecision(requeueRecorded, requeueApproval) {
		t.Fatal("sameDecision failed to match requeue decision")
	}
	requeueRecorded.VerificationMode = VerificationOperatorAsserted
	if sameDecision(requeueRecorded, requeueApproval) {
		t.Fatal("sameDecision matched requeue with unexpected verification mode")
	}
}

func TestPaymentSnapshotReportAndDiagnostics(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)

	t.Run("pending_with_empty_scope_leaves_diagnostics_nil", func(t *testing.T) {
		t.Parallel()
		snap := paymentSnapshot{
			payment: paymentRow{
				paymentID: "20000000-0000-7000-8000-0000000000bb",
				PayBy:     now.Add(time.Hour),
				Status:    statusPending,
				DBNow:     now,
			},
		}
		rep := snap.report(Handler{
			Provider: stubRecoverProvider{caps: provider.Capabilities{
				DedupeScope:       "simpay|https://pay.test|m1",
				IdempotencyWindow: time.Hour,
			}},
		})
		if rep.JobState != JobStateMissing || rep.Closed || rep.HadUncertain || !rep.WithinPayWindow {
			t.Fatalf("unexpected pending report: %+v", rep)
		}
		if rep.ScopeMatches != nil || rep.WithinDedupeWindow != nil {
			t.Fatalf("expected nil diagnostics for pending row, got scope=%v window=%v", rep.ScopeMatches, rep.WithinDedupeWindow)
		}
	})

	t.Run("uncertain_populates_scope_and_dedupe_window", func(t *testing.T) {
		t.Parallel()
		uncertainAt := now.Add(-10 * time.Minute)
		snap := paymentSnapshot{
			payment: paymentRow{
				paymentID:      "20000000-0000-7000-8000-0000000000bb",
				PayBy:          now.Add(time.Hour),
				Status:         statusUncertain,
				DedupeScope:    "simpay|https://pay.test|m1",
				UncertainSince: &uncertainAt,
				DBNow:          now,
			},
		}
		rep := snap.report(Handler{
			Provider: stubRecoverProvider{caps: provider.Capabilities{
				DedupeScope:       "simpay|https://pay.test|m1",
				IdempotencyWindow: time.Hour,
			}},
		})
		if !rep.HadUncertain || rep.Closed {
			t.Fatalf("unexpected uncertain flags: %+v", rep)
		}
		if rep.ScopeMatches == nil || !*rep.ScopeMatches {
			t.Fatalf("ScopeMatches = %v, want true", rep.ScopeMatches)
		}
		if rep.WithinDedupeWindow == nil || !*rep.WithinDedupeWindow {
			t.Fatalf("WithinDedupeWindow = %v, want true", rep.WithinDedupeWindow)
		}
	})
}
