package payrecover_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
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
	if _, err := payrecover.LoadApproval(good, "ops-pay"); err != nil {
		t.Fatalf("valid file failed: %v", err)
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
	unknown := filepath.Join(dir, "unknown.json")
	if err := os.WriteFile(unknown, []byte(`{"decision_id":"10000000-0000-7000-8000-0000000000aa","payment_id":"20000000-0000-7000-8000-0000000000bb","action":"inspect","actor":"ops-pay","reason":"triage","unexpected":1}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := payrecover.LoadApproval(unknown, "ops-pay"); !errors.Is(err, payrecover.ErrDenied) {
		t.Fatalf("unknown field got %v, want ErrDenied", err)
	}

	readOnlyOwner := filepath.Join(dir, "readonly.json")
	if err := os.WriteFile(readOnlyOwner, []byte(payload), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(readOnlyOwner, 0o400); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(readOnlyOwner, 0o600) })
	if _, err := payrecover.LoadApproval(readOnlyOwner, "ops-pay"); err != nil {
		t.Fatalf("0400 approval failed: %v", err)
	}

	for _, badMode := range []os.FileMode{0o444, 0o440, 0o640, 0o604} {
		p := filepath.Join(dir, "mode_"+badMode.String()+".json")
		if err := os.WriteFile(p, []byte(payload), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(p, badMode); err != nil {
			t.Fatal(err)
		}
		if _, err := payrecover.LoadApproval(p, "ops-pay"); !errors.Is(err, payrecover.ErrDenied) {
			t.Fatalf("mode %o got %v, want ErrDenied", badMode, err)
		}
	}

	secondDoc := filepath.Join(dir, "second.json")
	if err := os.WriteFile(secondDoc, []byte(payload+"\n"+payload), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := payrecover.LoadApproval(secondDoc, "ops-pay"); !errors.Is(err, payrecover.ErrDenied) {
		t.Fatalf("second JSON document got %v, want ErrDenied", err)
	}

	fifo := filepath.Join(dir, "approval.fifo")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := payrecover.LoadApproval(fifo, "ops-pay"); !errors.Is(err, payrecover.ErrDenied) {
		t.Fatalf("fifo approval got %v, want ErrDenied", err)
	}
	if _, err := payrecover.LoadApproval(dir, "ops-pay"); !errors.Is(err, payrecover.ErrDenied) {
		t.Fatalf("directory approval got %v, want ErrDenied", err)
	}
}

func TestRunFileRejectsInvalidApprovalBeforeBuildAndRedactsBuildError(t *testing.T) {
	type fileCfg struct {
		Operator     string `yaml:"Operator"`
		ApprovalFile string `yaml:"ApprovalFile"`
	}
	base := func(c *fileCfg) payrecover.Config {
		return payrecover.Config{Operator: c.Operator, ApprovalFile: c.ApprovalFile}
	}

	dir := t.TempDir()
	invalidApproval := filepath.Join(dir, "invalid.json")
	if err := os.WriteFile(invalidApproval, []byte(`{"decision_id":"10000000-0000-7000-8000-0000000000aa","payment_id":"20000000-0000-7000-8000-0000000000bb","action":"requeue_inquiry","actor":"ops-pay","reason":"missing fields"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	badCfgBytes, err := json.Marshal(fileCfg{Operator: "ops-pay", ApprovalFile: invalidApproval})
	if err != nil {
		t.Fatal(err)
	}
	badCfgPath := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(badCfgPath, badCfgBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	buildCalls := 0
	_, err = payrecover.RunFile(context.Background(), "payments", badCfgPath, base, func(fileCfg) (payrecover.Handler, error) {
		buildCalls++
		return payrecover.Handler{}, nil
	})
	if !errors.Is(err, payrecover.ErrDenied) || buildCalls != 0 {
		t.Fatalf("invalid approval got err=%v buildCalls=%d, want ErrDenied and 0", err, buildCalls)
	}

	validApproval := filepath.Join(dir, "valid.json")
	if err := os.WriteFile(validApproval, []byte(`{"decision_id":"10000000-0000-7000-8000-0000000000aa","payment_id":"20000000-0000-7000-8000-0000000000bb","action":"inspect","actor":"ops-pay","reason":"triage"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	goodCfgBytes, err := json.Marshal(fileCfg{Operator: "ops-pay", ApprovalFile: validApproval})
	if err != nil {
		t.Fatal(err)
	}
	goodCfgPath := filepath.Join(dir, "good.json")
	if err := os.WriteFile(goodCfgPath, goodCfgBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	const secret = "payment-build-secret-marker"
	_, err = payrecover.RunFile(context.Background(), "payments", goodCfgPath, base, func(fileCfg) (payrecover.Handler, error) {
		return payrecover.Handler{}, errors.New("provider init: " + secret)
	})
	if !errors.Is(err, payrecover.ErrUnavailable) || strings.Contains(err.Error(), secret) {
		t.Fatalf("build error got %v, want safe ErrUnavailable", err)
	}
}
