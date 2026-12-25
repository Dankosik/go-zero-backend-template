package payrecover_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/payments/provider"
	payrecover "example.com/backend/examples/payments/recover"
	jobenqueue "example.com/backend/internal/platform/jobs/enqueue"
)

func TestApprovalValidation(t *testing.T) {
	const (
		decisionID = "10000000-0000-7000-8000-0000000000aa"
		paymentID  = "20000000-0000-7000-8000-0000000000bb"
	)

	inspectBase := payrecover.Approval{
		ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionInspect,
		Actor: "ops-pay", Reason: "triage unresolved payment",
	}
	requeueInquiryBase := payrecover.Approval{
		ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionRequeueInquiry,
		Actor: "ops-pay", Reason: "provider recovered from outage",
		ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1, ExpectedInquiryCount: 3,
		ExpectedJobState: "cancelled", ExpectedJobAttempt: 4, Budget: 1,
	}
	retryPendingBase := payrecover.Approval{
		ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionRetryPreDispatch,
		Actor: "ops-pay", Reason: "worker config restored before dispatch",
		ExpectedStatus: "pending", ExpectedDispatchCount: 0, ExpectedInquiryCount: 0,
		ExpectedJobState: "discarded", ExpectedJobAttempt: 2, Budget: 1,
	}
	retryRetryableBase := payrecover.Approval{
		ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionRetryPreDispatch,
		Actor: "ops-pay", Reason: "rate limit cleared before dispatch",
		ExpectedStatus: "retryable", ExpectedDispatchCount: 1, ExpectedInquiryCount: 0,
		ExpectedJobState: "retryable", ExpectedJobAttempt: 2, Budget: 2,
	}
	confirmSucceededVerifiedBase := payrecover.Approval{
		ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionConfirmSucceeded,
		Actor: "ops-pay", Reason: "matched in provider ledger",
		ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1, ExpectedInquiryCount: 1,
		ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
		ProviderName: strings.Repeat("x", 64), ProviderChargeID: "chg_0001", RequireProviderCheck: true,
	}
	confirmSucceededAssertedBase := payrecover.Approval{
		ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionConfirmSucceeded,
		Actor: "ops-pay", Reason: "settled in external ledger report",
		EvidenceRef:    "settlement-2026-12-22",
		ExpectedStatus: "succeeded", ExpectedDispatchCount: 1, ExpectedInquiryCount: 1,
		ExpectedJobState: payrecover.JobStateMissing, ExpectedJobAttempt: 0,
		ProviderName: "simpay", ProviderChargeID: "chg_0001",
	}
	confirmDeclinedAssertedBase := payrecover.Approval{
		ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionConfirmDeclined,
		Actor: "ops-pay", Reason: "settlement report proved no charge",
		EvidenceRef:    "settlement-2026-12-22",
		ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1, ExpectedInquiryCount: 2,
		ExpectedJobState: "cancelled", ExpectedJobAttempt: 3,
		DeclineCode: "provider_settled_absent",
	}
	confirmDeclinedPreSendBase := payrecover.Approval{
		ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionConfirmDeclined,
		Actor: "ops-pay", Reason: "pre-send job discarded past pay_by",
		EvidenceRef:    "inc-pre-send-01",
		ExpectedStatus: "retryable", ExpectedDispatchCount: 0, ExpectedInquiryCount: 0,
		ExpectedJobState: "discarded", ExpectedJobAttempt: 10,
		DeclineCode: "expired_before_dispatch",
	}
	confirmDeclinedVerifiedBase := payrecover.Approval{
		ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionConfirmDeclined,
		Actor: "ops-pay", Reason: "provider returned long decline code",
		ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1,
		ExpectedJobState: "cancelled", ProviderName: "simpay", ProviderChargeID: "chg_0001",
		RequireProviderCheck: true, DeclineCode: strings.Repeat("d", 128),
	}

	valid := []struct {
		name string
		a    payrecover.Approval
	}{
		{"inspect", inspectBase},
		{"requeue_inquiry", requeueInquiryBase},
		{"retry_pre_dispatch_pending", retryPendingBase},
		{"retry_pre_dispatch_retryable", retryRetryableBase},
		{"confirm_succeeded_verified", confirmSucceededVerifiedBase},
		{"confirm_succeeded_asserted_missing_job", confirmSucceededAssertedBase},
		{"confirm_declined_asserted", confirmDeclinedAssertedBase},
		{"confirm_declined_pre_send_expired_retryable", confirmDeclinedPreSendBase},
		{"confirm_declined_max_decline_code_128", confirmDeclinedVerifiedBase},
	}
	for _, tc := range valid {
		t.Run("valid_"+tc.name, func(t *testing.T) {
			if err := tc.a.Validate(); err != nil {
				t.Fatalf("valid approval failed: %v", err)
			}
		})
	}

	t.Run("invalid_zero", func(t *testing.T) {
		if err := (payrecover.Approval{}).Validate(); !errors.Is(err, payrecover.ErrDenied) {
			t.Fatalf("got %v, want ErrDenied", err)
		}
	})

	mutations := []struct {
		name   string
		base   payrecover.Approval
		mutate func(*payrecover.Approval)
	}{
		{"uppercase_payment_id", inspectBase, func(a *payrecover.Approval) { a.PaymentID = strings.ToUpper(paymentID) }},
		{"unknown_action", inspectBase, func(a *payrecover.Approval) { a.Action = "force_refund" }},
		{"actor_control_char", inspectBase, func(a *payrecover.Approval) { a.Actor = "ops\npay" }},
		{"reason_over_512", inspectBase, func(a *payrecover.Approval) { a.Reason = strings.Repeat("r", 513) }},
		{"dependent_outcome_control_char", requeueInquiryBase, func(a *payrecover.Approval) { a.DependentOutcome = "bad\tline" }},
		{"evidence_ref_over_256", confirmDeclinedAssertedBase, func(a *payrecover.Approval) { a.EvidenceRef = strings.Repeat("e", 257) }},
		{"negative_expected_dispatch_count", retryPendingBase, func(a *payrecover.Approval) { a.ExpectedDispatchCount = -1 }},
		{"negative_expected_inquiry_count", requeueInquiryBase, func(a *payrecover.Approval) { a.ExpectedInquiryCount = -1 }},
		{"negative_expected_job_attempt", requeueInquiryBase, func(a *payrecover.Approval) { a.ExpectedJobAttempt = -1 }},
		{"negative_budget", requeueInquiryBase, func(a *payrecover.Approval) { a.Budget = -1 }},
		{"inspect_rejects_extra_budget", inspectBase, func(a *payrecover.Approval) { a.Budget = 1 }},
		{"inspect_rejects_extra_evidence_ref", inspectBase, func(a *payrecover.Approval) { a.EvidenceRef = "inc-1" }},
		{"confirm_succeeded_long_provider_name", confirmSucceededVerifiedBase, func(a *payrecover.Approval) { a.ProviderName = strings.Repeat("x", 65) }},
		{"confirm_succeeded_on_pending", confirmSucceededVerifiedBase, func(a *payrecover.Approval) { a.ExpectedStatus = "pending" }},
		{"confirm_succeeded_zero_dispatch_count", confirmSucceededVerifiedBase, func(a *payrecover.Approval) { a.ExpectedDispatchCount = 0 }},
		{"confirm_succeeded_running_job", confirmSucceededVerifiedBase, func(a *payrecover.Approval) { a.ExpectedJobState = "running" }},
		{"confirm_succeeded_empty_charge_id", confirmSucceededVerifiedBase, func(a *payrecover.Approval) { a.ProviderChargeID = "" }},
		{"confirm_succeeded_with_decline_code", confirmSucceededVerifiedBase, func(a *payrecover.Approval) { a.DeclineCode = "declined" }},
		{"confirm_succeeded_with_risk_acknowledged", confirmSucceededVerifiedBase, func(a *payrecover.Approval) { a.RiskAcknowledged = true }},
		{"confirm_succeeded_with_nonzero_budget", confirmSucceededVerifiedBase, func(a *payrecover.Approval) { a.Budget = 1 }},
		{"confirm_succeeded_without_evidence_or_check", confirmSucceededVerifiedBase, func(a *payrecover.Approval) { a.RequireProviderCheck = false }},
		{"confirm_declined_over_128_decline_code", confirmDeclinedAssertedBase, func(a *payrecover.Approval) { a.DeclineCode = strings.Repeat("d", 129) }},
		{"confirm_declined_on_succeeded", confirmDeclinedAssertedBase, func(a *payrecover.Approval) { a.ExpectedStatus = "succeeded" }},
		{"confirm_declined_with_nonzero_budget", confirmDeclinedAssertedBase, func(a *payrecover.Approval) { a.Budget = 1 }},
		{"confirm_declined_asserted_missing_evidence", confirmDeclinedAssertedBase, func(a *payrecover.Approval) { a.EvidenceRef = "" }},
		{"confirm_declined_verified_missing_charge_id", confirmDeclinedVerifiedBase, func(a *payrecover.Approval) { a.ProviderChargeID = "" }},
		{"confirm_declined_running_job", confirmDeclinedAssertedBase, func(a *payrecover.Approval) { a.ExpectedJobState = "running" }},
		{"confirm_declined_pre_send_cannot_require_provider_check", confirmDeclinedVerifiedBase, func(a *payrecover.Approval) { a.ExpectedStatus = "retryable" }},
		{"confirm_declined_asserted_control_char_provider_name", confirmDeclinedAssertedBase, func(a *payrecover.Approval) { a.ProviderName = "sim\npay" }},
		{"confirm_declined_asserted_charge_without_provider_name", confirmDeclinedAssertedBase, func(a *payrecover.Approval) { a.ProviderChargeID = "chg_1" }},
		{"requeue_inquiry_on_pending", requeueInquiryBase, func(a *payrecover.Approval) { a.ExpectedStatus = "pending" }},
		{"requeue_inquiry_zero_dispatch_count_on_uncertain", requeueInquiryBase, func(a *payrecover.Approval) {
			a.ExpectedStatus = "uncertain"
			a.ExpectedDispatchCount = 0
		}},
		{"requeue_inquiry_zero_budget", requeueInquiryBase, func(a *payrecover.Approval) { a.Budget = 0 }},
		{"requeue_inquiry_non_requeueable_job_state", requeueInquiryBase, func(a *payrecover.Approval) { a.ExpectedJobState = "completed" }},
		{"requeue_inquiry_forbids_provider_check", requeueInquiryBase, func(a *payrecover.Approval) { a.RequireProviderCheck = true }},
		{"requeue_inquiry_forbids_risk_acknowledged", requeueInquiryBase, func(a *payrecover.Approval) { a.RiskAcknowledged = true }},
		{"retry_pre_dispatch_on_uncertain", retryPendingBase, func(a *payrecover.Approval) { a.ExpectedStatus = "uncertain" }},
		{"retry_pre_dispatch_zero_budget", retryPendingBase, func(a *payrecover.Approval) { a.Budget = 0 }},
		{"retry_pre_dispatch_non_requeueable_job_state", retryPendingBase, func(a *payrecover.Approval) { a.ExpectedJobState = "running" }},
		{"retry_pre_dispatch_forbids_provider_name", retryRetryableBase, func(a *payrecover.Approval) { a.ProviderName = "simpay" }},
	}
	for _, tc := range mutations {
		t.Run("invalid_"+tc.name, func(t *testing.T) {
			if err := tc.base.Validate(); err != nil {
				t.Fatalf("baseline unexpectedly invalid: %v", err)
			}
			a := tc.base
			tc.mutate(&a)
			if err := a.Validate(); !errors.Is(err, payrecover.ErrDenied) {
				t.Fatalf("got %v, want ErrDenied", err)
			}
		})
	}
}

func TestLoadApprovalSecurityGuards(t *testing.T) {
	dir := t.TempDir()
	const payload = `{"decision_id":"10000000-0000-7000-8000-0000000000aa","payment_id":"20000000-0000-7000-8000-0000000000bb","action":"inspect","actor":"ops-pay","reason":"triage"}`
	good := filepath.Join(dir, "good.json")
	if err := os.WriteFile(good, []byte(payload), 0o600); err != nil {
		t.Fatal(err)
	}
	a, err := payrecover.LoadApproval(good, "ops-pay")
	if err != nil || a.Action != payrecover.ActionInspect {
		t.Fatalf("valid file failed: %+v, %v", a, err)
	}
	if _, err := payrecover.LoadApproval(good, "other-ops"); !errors.Is(err, payrecover.ErrDenied) {
		t.Fatalf("actor mismatch got %v, want ErrDenied", err)
	}
	if _, err := payrecover.LoadApproval(good, " "); !errors.Is(err, payrecover.ErrDenied) {
		t.Fatalf("blank operator got %v, want ErrDenied", err)
	}
	if _, err := payrecover.LoadApproval(dir, "ops-pay"); !errors.Is(err, payrecover.ErrDenied) {
		t.Fatalf("directory path got %v, want ErrDenied", err)
	}
	loose := filepath.Join(dir, "loose.json")
	if err := os.WriteFile(loose, []byte(payload), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := payrecover.LoadApproval(loose, "ops-pay"); !errors.Is(err, payrecover.ErrDenied) {
		t.Fatalf("world-readable file got %v, want ErrDenied", err)
	}
	groupReadable := filepath.Join(dir, "group.json")
	if err := os.WriteFile(groupReadable, []byte(payload), 0o640); err != nil {
		t.Fatal(err)
	}
	if _, err := payrecover.LoadApproval(groupReadable, "ops-pay"); !errors.Is(err, payrecover.ErrDenied) {
		t.Fatalf("group-readable file got %v, want ErrDenied", err)
	}
	unknownField := filepath.Join(dir, "unknown.json")
	if err := os.WriteFile(unknownField, []byte(`{"decision_id":"10000000-0000-7000-8000-0000000000aa","payment_id":"20000000-0000-7000-8000-0000000000bb","action":"inspect","actor":"ops-pay","reason":"triage","unexpected":true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := payrecover.LoadApproval(unknownField, "ops-pay"); !errors.Is(err, payrecover.ErrDenied) {
		t.Fatalf("unknown JSON field got %v, want ErrDenied", err)
	}
	invalidDomain := filepath.Join(dir, "invalid_domain.json")
	if err := os.WriteFile(invalidDomain, []byte(`{"decision_id":"10000000-0000-7000-8000-0000000000aa","payment_id":"20000000-0000-7000-8000-0000000000bb","action":"requeue_inquiry","actor":"ops-pay","reason":"missing fields"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := payrecover.LoadApproval(invalidDomain, "ops-pay"); !errors.Is(err, payrecover.ErrDenied) {
		t.Fatalf("domain-invalid file got %v, want ErrDenied", err)
	}
}

func TestRecoverPreDatabaseGuards(t *testing.T) {
	const (
		decisionID = "10000000-0000-7000-8000-0000000000aa"
		paymentID  = "20000000-0000-7000-8000-0000000000bb"
	)
	dummyPool := &pgxpool.Pool{}
	stubVerify := func(context.Context, string, string) (provider.VerifiedCharge, error) {
		return provider.VerifiedCharge{}, nil
	}
	confirmSucceeded := payrecover.Approval{
		ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionConfirmSucceeded,
		Actor: "ops-pay", Reason: "matched in ledger",
		ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1,
		ExpectedJobState: "cancelled", ProviderName: "simpay", ProviderChargeID: "chg_1",
		RequireProviderCheck: true,
	}
	confirmDeclined := payrecover.Approval{
		ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionConfirmDeclined,
		Actor: "ops-pay", Reason: "declined in ledger",
		ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1,
		ExpectedJobState: "cancelled", ProviderName: "simpay", ProviderChargeID: "chg_1",
		DeclineCode: "card_expired", RequireProviderCheck: true,
	}
	inspectApproval := payrecover.Approval{
		ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionInspect,
		Actor: "ops-pay", Reason: "triage",
	}

	if err := payrecover.CheckAccess(t.Context(), nil); !errors.Is(err, jobenqueue.ErrAccess) {
		t.Fatalf("CheckAccess(nil) = %v, want ErrAccess", err)
	}
	if _, err := payrecover.Inspect(t.Context(), nil, paymentID, payrecover.Handler{}); !errors.Is(err, payrecover.ErrUnavailable) {
		t.Fatalf("Inspect(nil pool) = %v, want ErrUnavailable", err)
	}
	if _, err := payrecover.Inspect(t.Context(), dummyPool, paymentID, payrecover.Handler{DispatchSettleWait: -time.Millisecond}); !errors.Is(err, payrecover.ErrUnavailable) {
		t.Fatalf("Inspect(negative settle wait) = %v, want ErrUnavailable", err)
	}
	if _, err := payrecover.Inspect(t.Context(), dummyPool, "not-a-uuid", payrecover.Handler{}); !errors.Is(err, payrecover.ErrDenied) {
		t.Fatalf("Inspect(invalid uuid) = %v, want ErrDenied", err)
	}
	if _, err := payrecover.Run(t.Context(), dummyPool, payrecover.Approval{}, payrecover.Handler{}); !errors.Is(err, payrecover.ErrDenied) {
		t.Fatalf("Run(invalid approval) = %v, want ErrDenied", err)
	}
	if _, err := payrecover.Run(t.Context(), nil, confirmSucceeded, payrecover.Handler{Verify: stubVerify}); !errors.Is(err, payrecover.ErrUnavailable) {
		t.Fatalf("Run(nil pool) = %v, want ErrUnavailable", err)
	}
	if _, err := payrecover.Run(t.Context(), nil, inspectApproval, payrecover.Handler{}); !errors.Is(err, payrecover.ErrUnavailable) {
		t.Fatalf("Run(inspect, nil pool) = %v, want ErrUnavailable", err)
	}
	if _, err := payrecover.Run(t.Context(), dummyPool, confirmSucceeded, payrecover.Handler{Verify: stubVerify, DispatchSettleWait: -time.Millisecond}); !errors.Is(err, payrecover.ErrUnavailable) {
		t.Fatalf("Run(negative settle wait) = %v, want ErrUnavailable", err)
	}
	if _, err := payrecover.Run(t.Context(), dummyPool, confirmSucceeded, payrecover.Handler{}); !errors.Is(err, payrecover.ErrUnavailable) {
		t.Fatalf("Run(confirm_succeeded requiring verify without Verify hook) = %v, want ErrUnavailable", err)
	}
	if _, err := payrecover.Run(t.Context(), dummyPool, confirmDeclined, payrecover.Handler{}); !errors.Is(err, payrecover.ErrUnavailable) {
		t.Fatalf("Run(confirm_declined requiring verify without Verify hook) = %v, want ErrUnavailable", err)
	}
	if _, err := payrecover.RunFile[payrecover.Config](t.Context(), "payments", "", nil, func(payrecover.Config) (payrecover.Handler, error) {
		return payrecover.Handler{}, nil
	}); !errors.Is(err, payrecover.ErrDenied) {
		t.Fatalf("RunFile(nil base) = %v, want ErrDenied", err)
	}
	if _, err := payrecover.RunFile[payrecover.Config](t.Context(), "payments", "", func(c *payrecover.Config) payrecover.Config {
		return *c
	}, nil); !errors.Is(err, payrecover.ErrDenied) {
		t.Fatalf("RunFile(nil build) = %v, want ErrDenied", err)
	}
}
