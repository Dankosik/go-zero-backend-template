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
	valid := []struct {
		name string
		a    payrecover.Approval
	}{
		{
			name: "inspect",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionInspect,
				Actor: "ops-pay", Reason: "triage unresolved payment",
			},
		},
		{
			name: "requeue_inquiry",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionRequeueInquiry,
				Actor: "ops-pay", Reason: "provider recovered from outage",
				ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1, ExpectedInquiryCount: 3,
				ExpectedJobState: "cancelled", ExpectedJobAttempt: 4, Budget: 1,
			},
		},
		{
			name: "retry_pre_dispatch_pending",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionRetryPreDispatch,
				Actor: "ops-pay", Reason: "worker config restored before dispatch",
				ExpectedStatus: "pending", ExpectedDispatchCount: 0, ExpectedInquiryCount: 0,
				ExpectedJobState: "discarded", ExpectedJobAttempt: 2, Budget: 1,
			},
		},
		{
			name: "retry_pre_dispatch_retryable",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionRetryPreDispatch,
				Actor: "ops-pay", Reason: "rate limit cleared before dispatch",
				ExpectedStatus: "retryable", ExpectedDispatchCount: 1, ExpectedInquiryCount: 0,
				ExpectedJobState: "retryable", ExpectedJobAttempt: 2, Budget: 2,
			},
		},
		{
			name: "confirm_succeeded_verified",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionConfirmSucceeded,
				Actor: "ops-pay", Reason: "matched in provider ledger",
				ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1, ExpectedInquiryCount: 1,
				ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
				ProviderName: strings.Repeat("x", 64), ProviderChargeID: "chg_0001", RequireProviderCheck: true,
			},
		},
		{
			name: "confirm_succeeded_asserted_missing_job",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionConfirmSucceeded,
				Actor: "ops-pay", Reason: "settled in external ledger report",
				EvidenceRef:    "settlement-2026-12-22",
				ExpectedStatus: "succeeded", ExpectedDispatchCount: 1, ExpectedInquiryCount: 1,
				ExpectedJobState: payrecover.JobStateMissing, ExpectedJobAttempt: 0,
				ProviderName: "simpay", ProviderChargeID: "chg_0001",
			},
		},
		{
			name: "confirm_declined_asserted",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionConfirmDeclined,
				Actor: "ops-pay", Reason: "settlement report proved no charge",
				EvidenceRef:    "settlement-2026-12-22",
				ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1, ExpectedInquiryCount: 2,
				ExpectedJobState: "cancelled", ExpectedJobAttempt: 3,
				DeclineCode: "provider_settled_absent",
			},
		},
		{
			name: "confirm_declined_pre_send_expired_retryable",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionConfirmDeclined,
				Actor: "ops-pay", Reason: "pre-send job discarded past pay_by",
				EvidenceRef:    "inc-pre-send-01",
				ExpectedStatus: "retryable", ExpectedDispatchCount: 0, ExpectedInquiryCount: 0,
				ExpectedJobState: "discarded", ExpectedJobAttempt: 10,
				DeclineCode: "expired_before_dispatch",
			},
		},
		{
			name: "confirm_declined_max_decline_code_128",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionConfirmDeclined,
				Actor: "ops-pay", Reason: "provider returned long decline code",
				ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1,
				ExpectedJobState: "cancelled", ProviderName: "simpay", ProviderChargeID: "chg_0001",
				RequireProviderCheck: true, DeclineCode: strings.Repeat("d", 128),
			},
		},
	}
	for _, tc := range valid {
		t.Run("valid_"+tc.name, func(t *testing.T) {
			if err := tc.a.Validate(); err != nil {
				t.Fatalf("valid approval failed: %v", err)
			}
		})
	}

	invalid := []struct {
		name string
		a    payrecover.Approval
	}{
		{name: "zero", a: payrecover.Approval{}},
		{
			name: "uppercase_payment_id",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: strings.ToUpper(paymentID), Action: payrecover.ActionInspect,
				Actor: "ops-pay", Reason: "triage",
			},
		},
		{
			name: "unknown_action",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: "force_refund",
				Actor: "ops-pay", Reason: "unsupported action",
			},
		},
		{
			name: "actor_control_char",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionInspect,
				Actor: "ops\npay", Reason: "triage",
			},
		},
		{
			name: "reason_over_512",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionInspect,
				Actor: "ops-pay", Reason: strings.Repeat("r", 513),
			},
		},
		{
			name: "dependent_outcome_control_char",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionRequeueInquiry,
				Actor: "ops-pay", Reason: "requeue", DependentOutcome: "bad\tline",
				ExpectedStatus: "uncertain", ExpectedDispatchCount: 1, ExpectedJobState: "cancelled", Budget: 1,
			},
		},
		{
			name: "evidence_ref_over_256",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionConfirmDeclined,
				Actor: "ops-pay", Reason: "declined", EvidenceRef: strings.Repeat("e", 257),
				ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1, ExpectedJobState: "cancelled",
				DeclineCode: "declined",
			},
		},
		{
			name: "negative_expected_dispatch_count",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionRetryPreDispatch,
				Actor: "ops-pay", Reason: "retry",
				ExpectedStatus: "pending", ExpectedDispatchCount: -1, ExpectedJobState: "discarded", Budget: 1,
			},
		},
		{
			name: "negative_expected_inquiry_count",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionRequeueInquiry,
				Actor: "ops-pay", Reason: "requeue",
				ExpectedStatus: "uncertain", ExpectedDispatchCount: 1, ExpectedInquiryCount: -1,
				ExpectedJobState: "cancelled", Budget: 1,
			},
		},
		{
			name: "negative_expected_job_attempt",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionRequeueInquiry,
				Actor: "ops-pay", Reason: "requeue",
				ExpectedStatus: "uncertain", ExpectedDispatchCount: 1, ExpectedJobState: "cancelled",
				ExpectedJobAttempt: -1, Budget: 1,
			},
		},
		{
			name: "negative_budget",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionRequeueInquiry,
				Actor: "ops-pay", Reason: "requeue",
				ExpectedStatus: "uncertain", ExpectedDispatchCount: 1, ExpectedJobState: "cancelled",
				Budget: -1,
			},
		},
		{
			name: "inspect_rejects_extra_budget",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionInspect,
				Actor: "ops-pay", Reason: "triage", Budget: 1,
			},
		},
		{
			name: "inspect_rejects_extra_evidence_ref",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionInspect,
				Actor: "ops-pay", Reason: "triage", EvidenceRef: "inc-1",
			},
		},
		{
			name: "confirm_succeeded_long_provider_name",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionConfirmSucceeded,
				Actor: "ops-pay", Reason: "matched in provider ledger",
				ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1,
				ExpectedJobState: "cancelled", ProviderName: strings.Repeat("x", 65),
				ProviderChargeID: "chg_0001", RequireProviderCheck: true,
			},
		},
		{
			name: "confirm_succeeded_on_pending",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionConfirmSucceeded,
				Actor: "ops-pay", Reason: "never dispatched",
				ExpectedStatus: "pending", ExpectedDispatchCount: 1,
				ExpectedJobState: "cancelled", ProviderName: "simpay",
				ProviderChargeID: "chg_0001", RequireProviderCheck: true,
			},
		},
		{
			name: "confirm_succeeded_zero_dispatch_count",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionConfirmSucceeded,
				Actor: "ops-pay", Reason: "zero dispatch",
				ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 0,
				ExpectedJobState: "cancelled", ProviderName: "simpay",
				ProviderChargeID: "chg_0001", RequireProviderCheck: true,
			},
		},
		{
			name: "confirm_succeeded_running_job",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionConfirmSucceeded,
				Actor: "ops-pay", Reason: "job still running",
				ExpectedStatus: "dispatching", ExpectedDispatchCount: 1,
				ExpectedJobState: "running", ProviderName: "simpay",
				ProviderChargeID: "chg_0001", RequireProviderCheck: true,
			},
		},
		{
			name: "confirm_succeeded_empty_charge_id",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionConfirmSucceeded,
				Actor: "ops-pay", Reason: "missing charge id",
				ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1,
				ExpectedJobState: "cancelled", ProviderName: "simpay",
				RequireProviderCheck: true,
			},
		},
		{
			name: "confirm_succeeded_with_decline_code",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionConfirmSucceeded,
				Actor: "ops-pay", Reason: "contradictory decline code",
				ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1,
				ExpectedJobState: "cancelled", ProviderName: "simpay",
				ProviderChargeID: "chg_0001", DeclineCode: "declined", RequireProviderCheck: true,
			},
		},
		{
			name: "confirm_succeeded_with_risk_acknowledged",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionConfirmSucceeded,
				Actor: "ops-pay", Reason: "risk flag forbidden",
				ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1,
				ExpectedJobState: "cancelled", ProviderName: "simpay",
				ProviderChargeID: "chg_0001", RequireProviderCheck: true, RiskAcknowledged: true,
			},
		},
		{
			name: "confirm_succeeded_with_nonzero_budget",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionConfirmSucceeded,
				Actor: "ops-pay", Reason: "budget forbidden",
				ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1,
				ExpectedJobState: "cancelled", ProviderName: "simpay",
				ProviderChargeID: "chg_0001", RequireProviderCheck: true, Budget: 1,
			},
		},
		{
			name: "confirm_declined_over_128_decline_code",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionConfirmDeclined,
				Actor: "ops-pay", Reason: "too long decline code",
				EvidenceRef: "inc-01", ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1,
				ExpectedJobState: "cancelled", DeclineCode: strings.Repeat("d", 129),
			},
		},
		{
			name: "confirm_declined_on_succeeded",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionConfirmDeclined,
				Actor: "ops-pay", Reason: "cannot decline succeeded payment",
				EvidenceRef: "inc-01", ExpectedStatus: "succeeded", ExpectedDispatchCount: 1,
				ExpectedJobState: "completed", DeclineCode: "declined",
			},
		},
		{
			name: "confirm_declined_with_nonzero_budget",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionConfirmDeclined,
				Actor: "ops-pay", Reason: "budget forbidden",
				EvidenceRef: "inc-01", ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1,
				ExpectedJobState: "cancelled", DeclineCode: "declined", Budget: 1,
			},
		},
		{
			name: "confirm_declined_asserted_missing_evidence",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionConfirmDeclined,
				Actor: "ops-pay", Reason: "missing evidence ref",
				ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1,
				ExpectedJobState: "cancelled", DeclineCode: "declined",
			},
		},
		{
			name: "confirm_declined_verified_missing_charge_id",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionConfirmDeclined,
				Actor: "ops-pay", Reason: "missing provider charge id",
				ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1,
				ExpectedJobState: "cancelled", DeclineCode: "declined",
				ProviderName: "simpay", RequireProviderCheck: true,
			},
		},
		{
			name: "requeue_inquiry_on_pending",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionRequeueInquiry,
				Actor: "ops-pay", Reason: "never dispatched",
				ExpectedStatus: "pending", ExpectedDispatchCount: 0,
				ExpectedJobState: "discarded", Budget: 1,
			},
		},
		{
			name: "requeue_inquiry_zero_dispatch_count_on_uncertain",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionRequeueInquiry,
				Actor: "ops-pay", Reason: "zero dispatches",
				ExpectedStatus: "uncertain", ExpectedDispatchCount: 0,
				ExpectedJobState: "cancelled", Budget: 1,
			},
		},
		{
			name: "requeue_inquiry_zero_budget",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionRequeueInquiry,
				Actor: "ops-pay", Reason: "zero budget",
				ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1,
				ExpectedJobState: "cancelled", Budget: 0,
			},
		},
		{
			name: "requeue_inquiry_non_requeueable_job_state",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionRequeueInquiry,
				Actor: "ops-pay", Reason: "completed job",
				ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1,
				ExpectedJobState: "completed", Budget: 1,
			},
		},
		{
			name: "requeue_inquiry_forbids_provider_check",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionRequeueInquiry,
				Actor: "ops-pay", Reason: "forbidden flag",
				ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1,
				ExpectedJobState: "cancelled", Budget: 1, RequireProviderCheck: true,
			},
		},
		{
			name: "requeue_inquiry_forbids_risk_acknowledged",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionRequeueInquiry,
				Actor: "ops-pay", Reason: "forbidden flag",
				ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1,
				ExpectedJobState: "cancelled", Budget: 1, RiskAcknowledged: true,
			},
		},
		{
			name: "retry_pre_dispatch_on_uncertain",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionRetryPreDispatch,
				Actor: "ops-pay", Reason: "unsafe retry",
				ExpectedStatus: "uncertain", ExpectedDispatchCount: 1,
				ExpectedJobState: "discarded", Budget: 1,
			},
		},
		{
			name: "retry_pre_dispatch_zero_budget",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionRetryPreDispatch,
				Actor: "ops-pay", Reason: "zero budget",
				ExpectedStatus: "pending", ExpectedDispatchCount: 0,
				ExpectedJobState: "discarded", Budget: 0,
			},
		},
		{
			name: "retry_pre_dispatch_non_requeueable_job_state",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionRetryPreDispatch,
				Actor: "ops-pay", Reason: "running job",
				ExpectedStatus: "pending", ExpectedDispatchCount: 0,
				ExpectedJobState: "running", Budget: 1,
			},
		},
		{
			name: "retry_pre_dispatch_forbids_provider_name",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionRetryPreDispatch,
				Actor: "ops-pay", Reason: "provider field forbidden",
				ExpectedStatus: "retryable", ExpectedDispatchCount: 0,
				ExpectedJobState: "discarded", Budget: 1, ProviderName: "simpay",
			},
		},
		{
			name: "confirm_succeeded_without_evidence_or_check",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionConfirmSucceeded,
				Actor: "ops-pay", Reason: "missing evidence",
				ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1,
				ExpectedJobState: "cancelled", ProviderName: "simpay", ProviderChargeID: "chg_1",
			},
		},
		{
			name: "confirm_declined_running_job",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionConfirmDeclined,
				Actor: "ops-pay", Reason: "still running",
				EvidenceRef: "inc-1", ExpectedStatus: "dispatching", ExpectedDispatchCount: 1,
				ExpectedJobState: "running", DeclineCode: "declined",
			},
		},
		{
			name: "confirm_declined_pre_send_cannot_require_provider_check",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionConfirmDeclined,
				Actor: "ops-pay", Reason: "never dispatched",
				ExpectedStatus: "retryable", ExpectedDispatchCount: 0,
				ExpectedJobState: "discarded", DeclineCode: "expired_before_dispatch",
				ProviderName: "simpay", ProviderChargeID: "chg_1", RequireProviderCheck: true,
			},
		},
		{
			name: "confirm_declined_asserted_control_char_provider_name",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionConfirmDeclined,
				Actor: "ops-pay", Reason: "control char provider",
				EvidenceRef: "inc-1", ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1,
				ExpectedJobState: "cancelled", DeclineCode: "declined",
				ProviderName: "sim\npay",
			},
		},
		{
			name: "confirm_declined_asserted_charge_without_provider_name",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionConfirmDeclined,
				Actor: "ops-pay", Reason: "orphan charge id",
				EvidenceRef: "inc-1", ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1,
				ExpectedJobState: "cancelled", DeclineCode: "declined",
				ProviderChargeID: "chg_1",
			},
		},
	}
	for _, tc := range invalid {
		t.Run("invalid_"+tc.name, func(t *testing.T) {
			if err := tc.a.Validate(); !errors.Is(err, payrecover.ErrDenied) {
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
