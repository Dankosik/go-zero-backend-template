package payrecover_test

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	payrecover "example.com/backend/examples/payments/recover"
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
			name: "confirm_declined_over_128_decline_code",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionConfirmDeclined,
				Actor: "ops-pay", Reason: "too long decline code",
				EvidenceRef: "inc-01", ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1,
				ExpectedJobState: "cancelled", DeclineCode: strings.Repeat("d", 129),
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
			name: "retry_pre_dispatch_on_uncertain",
			a: payrecover.Approval{
				ID: decisionID, PaymentID: paymentID, Action: payrecover.ActionRetryPreDispatch,
				Actor: "ops-pay", Reason: "unsafe retry",
				ExpectedStatus: "uncertain", ExpectedDispatchCount: 1,
				ExpectedJobState: "discarded", Budget: 1,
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
	loose := filepath.Join(dir, "loose.json")
	if err := os.WriteFile(loose, []byte(payload), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := payrecover.LoadApproval(loose, "ops-pay"); !errors.Is(err, payrecover.ErrDenied) {
		t.Fatalf("world-readable file got %v, want ErrDenied", err)
	}
	invalidDomain := filepath.Join(dir, "invalid_domain.json")
	if err := os.WriteFile(invalidDomain, []byte(`{"decision_id":"10000000-0000-7000-8000-0000000000aa","payment_id":"20000000-0000-7000-8000-0000000000bb","action":"requeue_inquiry","actor":"ops-pay","reason":"missing fields"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := payrecover.LoadApproval(invalidDomain, "ops-pay"); !errors.Is(err, payrecover.ErrDenied) {
		t.Fatalf("domain-invalid file got %v, want ErrDenied", err)
	}
}
