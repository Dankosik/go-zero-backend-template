package mailrecover_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	mailrecover "example.com/backend/internal/platform/mail/recover"
)

func TestApprovalValidation(t *testing.T) {
	const (
		decisionID = "10000000-0000-4000-8000-00000000000a"
		deliveryID = "20000000-0000-4000-8000-00000000000b"
	)
	future := time.Now().UTC().Add(time.Hour)

	valid := []struct {
		name string
		a    mailrecover.Approval
	}{
		{
			name: "inspect",
			a: mailrecover.Approval{
				ID: decisionID, DeliveryID: deliveryID, Action: mailrecover.ActionInspect,
				Actor: "ops-1", Reason: "triage stalled delivery",
			},
		},
		{
			name: "retry_discarded_retryable",
			a: mailrecover.Approval{
				ID: decisionID, DeliveryID: deliveryID, Action: mailrecover.ActionRetry,
				Actor: "ops-1", Reason: "contact restored",
				ExpectedStatus: "retryable", ExpectedAttempt: 0,
				ExpectedJobState: "discarded", ExpectedJobAttempt: 10, Budget: 1,
			},
		},
		{
			name: "retry_idempotent_uncertain",
			a: mailrecover.Approval{
				ID: decisionID, DeliveryID: deliveryID, Action: mailrecover.ActionRetryIdempotent,
				Actor: "ops-1", Reason: "replay within 22h",
				ExpectedStatus: "uncertain", ExpectedAttempt: 1,
				ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 1,
			},
		},
		{
			name: "confirm_accepted_retrieved",
			a: mailrecover.Approval{
				ID: decisionID, DeliveryID: deliveryID, Action: mailrecover.ActionConfirmAccepted,
				Actor: "ops-1", Reason: "matched in resend",
				ExpectedStatus: "needs_reconciliation", ExpectedAttempt: 1,
				ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
				ProviderName: "resend", ProviderMessageID: "re_123", RequireProviderCheck: true,
			},
		},
		{
			name: "confirm_accepted_operator_asserted",
			a: mailrecover.Approval{
				ID: decisionID, DeliveryID: deliveryID, Action: mailrecover.ActionConfirmAccepted,
				Actor: "ops-1", Reason: "smtp receipt confirmed",
				EvidenceRef:    "ticket-42",
				ExpectedStatus: "needs_reconciliation", ExpectedAttempt: 1,
				ExpectedJobState: "cancelled", ExpectedJobAttempt: 1,
				ProviderName: "postbox", ProviderMessageID: "pb-9",
			},
		},
		{
			name: "dispose_needs_reconciliation",
			a: mailrecover.Approval{
				ID: decisionID, DeliveryID: deliveryID, Action: mailrecover.ActionDispose,
				Actor: "ops-1", Reason: "invitation obsolete",
				DependentOutcome: "owner accepted no email",
				ExpectedStatus:   "needs_reconciliation", ExpectedAttempt: 1,
				ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
			},
		},
		{
			name: "reissue_failed_permanent",
			a: mailrecover.Approval{
				ID: decisionID, DeliveryID: deliveryID, Action: mailrecover.ActionReissue,
				Actor: "ops-1", Reason: "recipient fixed",
				DependentOutcome: "single replacement email authorized",
				ExpectedStatus:   "failed_permanent", ExpectedAttempt: 1,
				ExpectedJobState: "cancelled", ExpectedJobAttempt: 1,
				ReissueSendBy: future,
			},
		},
		{
			name: "reissue_needs_reconciliation_with_risk",
			a: mailrecover.Approval{
				ID: decisionID, DeliveryID: deliveryID, Action: mailrecover.ActionReissue,
				Actor: "ops-1", Reason: "window expired",
				DependentOutcome: "owner accepted possible duplicate",
				RiskAcknowledged: true,
				ExpectedStatus:   "needs_reconciliation", ExpectedAttempt: 1,
				ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
				ReissueTemplateVer: 2, ReissueSendBy: future,
			},
		},
	}

	for _, tc := range valid {
		t.Run("valid_"+tc.name, func(t *testing.T) {
			if err := tc.a.Validate(); err != nil {
				t.Fatalf("unexpected validation error: %v", err)
			}
		})
	}

	invalid := []struct {
		name string
		a    mailrecover.Approval
	}{
		{name: "zero_value", a: mailrecover.Approval{}},
		{
			name: "uppercase_uuid",
			a: mailrecover.Approval{
				ID: strings.ToUpper(decisionID), DeliveryID: deliveryID, Action: mailrecover.ActionInspect,
				Actor: "ops-1", Reason: "check",
			},
		},
		{
			name: "retry_uncertain_rejected",
			a: mailrecover.Approval{
				ID: decisionID, DeliveryID: deliveryID, Action: mailrecover.ActionRetry,
				Actor: "ops-1", Reason: "wrong action",
				ExpectedStatus: "uncertain", ExpectedAttempt: 1,
				ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 1,
			},
		},
		{
			name: "retry_running_rejected",
			a: mailrecover.Approval{
				ID: decisionID, DeliveryID: deliveryID, Action: mailrecover.ActionRetry,
				Actor: "ops-1", Reason: "job running",
				ExpectedStatus: "retryable", ExpectedAttempt: 0,
				ExpectedJobState: "running", ExpectedJobAttempt: 1, Budget: 1,
			},
		},
		{
			name: "retry_zero_budget",
			a: mailrecover.Approval{
				ID: decisionID, DeliveryID: deliveryID, Action: mailrecover.ActionRetry,
				Actor: "ops-1", Reason: "no budget",
				ExpectedStatus: "retryable", ExpectedAttempt: 0,
				ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 0,
			},
		},
		{
			name: "retry_idempotent_on_needs_reconciliation",
			a: mailrecover.Approval{
				ID: decisionID, DeliveryID: deliveryID, Action: mailrecover.ActionRetryIdempotent,
				Actor: "ops-1", Reason: "not allowed",
				ExpectedStatus: "needs_reconciliation", ExpectedAttempt: 1,
				ExpectedJobState: "cancelled", ExpectedJobAttempt: 2, Budget: 1,
			},
		},
		{
			name: "confirm_accepted_asserted_without_evidence",
			a: mailrecover.Approval{
				ID: decisionID, DeliveryID: deliveryID, Action: mailrecover.ActionConfirmAccepted,
				Actor: "ops-1", Reason: "missing evidence",
				ExpectedStatus: "needs_reconciliation", ExpectedAttempt: 1,
				ExpectedJobState: "cancelled", ExpectedJobAttempt: 1,
				ProviderName: "postbox", ProviderMessageID: "pb-1",
			},
		},
		{
			name: "dispose_without_dependent_outcome",
			a: mailrecover.Approval{
				ID: decisionID, DeliveryID: deliveryID, Action: mailrecover.ActionDispose,
				Actor: "ops-1", Reason: "close",
				ExpectedStatus: "needs_reconciliation", ExpectedAttempt: 1,
				ExpectedJobState: "cancelled", ExpectedJobAttempt: 1,
			},
		},
		{
			name: "reissue_needs_reconciliation_without_risk_ack",
			a: mailrecover.Approval{
				ID: decisionID, DeliveryID: deliveryID, Action: mailrecover.ActionReissue,
				Actor: "ops-1", Reason: "forgot risk ack",
				DependentOutcome: "new email",
				ExpectedStatus:   "needs_reconciliation", ExpectedAttempt: 1,
				ExpectedJobState: "cancelled", ExpectedJobAttempt: 1,
				ReissueSendBy: future,
			},
		},
		{
			name: "reissue_accepted_rejected",
			a: mailrecover.Approval{
				ID: decisionID, DeliveryID: deliveryID, Action: mailrecover.ActionReissue,
				Actor: "ops-1", Reason: "already sent",
				DependentOutcome: "dup",
				ExpectedStatus:   "accepted", ExpectedAttempt: 1,
				ExpectedJobState: "completed", ExpectedJobAttempt: 1,
				ReissueSendBy: future,
			},
		},
		{
			name: "reissue_without_send_by",
			a: mailrecover.Approval{
				ID: decisionID, DeliveryID: deliveryID, Action: mailrecover.ActionReissue,
				Actor: "ops-1", Reason: "no deadline",
				DependentOutcome: "new email",
				ExpectedStatus:   "failed_permanent", ExpectedAttempt: 1,
				ExpectedJobState: "cancelled", ExpectedJobAttempt: 1,
			},
		},
		{
			name: "control_char_in_reason",
			a: mailrecover.Approval{
				ID: decisionID, DeliveryID: deliveryID, Action: mailrecover.ActionInspect,
				Actor: "ops-1", Reason: "line1\nline2",
			},
		},
	}

	for _, tc := range invalid {
		t.Run("invalid_"+tc.name, func(t *testing.T) {
			if err := tc.a.Validate(); !errors.Is(err, mailrecover.ErrDenied) {
				t.Fatalf("got %v, want ErrDenied", err)
			}
		})
	}
}

func TestLoadApprovalSecurityGuards(t *testing.T) {
	dir := t.TempDir()
	const payload = `{"decision_id":"10000000-0000-4000-8000-000000000001","delivery_id":"20000000-0000-4000-8000-000000000002","action":"inspect","actor":"ops-1","reason":"triage"}`

	good := filepath.Join(dir, "good.json")
	if err := os.WriteFile(good, []byte(payload), 0o600); err != nil {
		t.Fatal(err)
	}
	a, err := mailrecover.LoadApproval(good, "ops-1")
	if err != nil || a.Action != mailrecover.ActionInspect {
		t.Fatalf("valid approval failed: %+v, %v", a, err)
	}
	if _, err := mailrecover.LoadApproval(good, "ops-2"); !errors.Is(err, mailrecover.ErrDenied) {
		t.Fatalf("actor mismatch got %v, want ErrDenied", err)
	}

	worldReadable := filepath.Join(dir, "loose.json")
	if err := os.WriteFile(worldReadable, []byte(payload), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := mailrecover.LoadApproval(worldReadable, "ops-1"); !errors.Is(err, mailrecover.ErrDenied) {
		t.Fatalf("world-readable approval got %v, want ErrDenied", err)
	}

	unknownField := filepath.Join(dir, "unknown.json")
	if err := os.WriteFile(unknownField, []byte(`{"decision_id":"10000000-0000-4000-8000-000000000001","delivery_id":"20000000-0000-4000-8000-000000000002","action":"inspect","actor":"ops-1","reason":"triage","extra":true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := mailrecover.LoadApproval(unknownField, "ops-1"); !errors.Is(err, mailrecover.ErrDenied) {
		t.Fatalf("unknown JSON member got %v, want ErrDenied", err)
	}

	readOnlyOwner := filepath.Join(dir, "readonly.json")
	if err := os.WriteFile(readOnlyOwner, []byte(payload), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(readOnlyOwner, 0o400); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(readOnlyOwner, 0o600) })
	if _, err := mailrecover.LoadApproval(readOnlyOwner, "ops-1"); err != nil {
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
		if _, err := mailrecover.LoadApproval(p, "ops-1"); !errors.Is(err, mailrecover.ErrDenied) {
			t.Fatalf("mode %o got %v, want ErrDenied", badMode, err)
		}
	}

	secondDoc := filepath.Join(dir, "second.json")
	if err := os.WriteFile(secondDoc, []byte(payload+"\n"+payload), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := mailrecover.LoadApproval(secondDoc, "ops-1"); !errors.Is(err, mailrecover.ErrDenied) {
		t.Fatalf("second JSON document got %v, want ErrDenied", err)
	}

	fifo := filepath.Join(dir, "approval.fifo")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := mailrecover.LoadApproval(fifo, "ops-1"); !errors.Is(err, mailrecover.ErrDenied) {
		t.Fatalf("fifo approval got %v, want ErrDenied", err)
	}
	if _, err := mailrecover.LoadApproval(dir, "ops-1"); !errors.Is(err, mailrecover.ErrDenied) {
		t.Fatalf("directory approval got %v, want ErrDenied", err)
	}
}

func TestRunFileRejectsInvalidApprovalBeforeBuildAndRedactsBuildError(t *testing.T) {
	type fileCfg struct {
		Operator     string `yaml:"Operator"`
		ApprovalFile string `yaml:"ApprovalFile"`
	}
	base := func(c *fileCfg) mailrecover.Config {
		return mailrecover.Config{Operator: c.Operator, ApprovalFile: c.ApprovalFile}
	}

	dir := t.TempDir()
	invalidApproval := filepath.Join(dir, "invalid.json")
	if err := os.WriteFile(invalidApproval, []byte(`{"decision_id":"10000000-0000-4000-8000-000000000001","delivery_id":"20000000-0000-4000-8000-000000000002","action":"retry","actor":"ops-1","reason":"missing fields"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	badCfgBytes, err := json.Marshal(fileCfg{Operator: "ops-1", ApprovalFile: invalidApproval})
	if err != nil {
		t.Fatal(err)
	}
	badCfgPath := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(badCfgPath, badCfgBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	buildCalls := 0
	_, err = mailrecover.RunFile(context.Background(), "invitations", badCfgPath, base, func(fileCfg) (mailrecover.Handler, error) {
		buildCalls++
		return mailrecover.Handler{}, nil
	})
	if !errors.Is(err, mailrecover.ErrDenied) || buildCalls != 0 {
		t.Fatalf("invalid approval got err=%v buildCalls=%d, want ErrDenied and 0", err, buildCalls)
	}

	validApproval := filepath.Join(dir, "valid.json")
	if err := os.WriteFile(validApproval, []byte(`{"decision_id":"10000000-0000-4000-8000-000000000001","delivery_id":"20000000-0000-4000-8000-000000000002","action":"inspect","actor":"ops-1","reason":"triage"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	goodCfgBytes, err := json.Marshal(fileCfg{Operator: "ops-1", ApprovalFile: validApproval})
	if err != nil {
		t.Fatal(err)
	}
	goodCfgPath := filepath.Join(dir, "good.json")
	if err := os.WriteFile(goodCfgPath, goodCfgBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	const secret = "mail-build-secret-marker"
	_, err = mailrecover.RunFile(context.Background(), "invitations", goodCfgPath, base, func(fileCfg) (mailrecover.Handler, error) {
		return mailrecover.Handler{}, errors.New("resend init: " + secret)
	})
	if !errors.Is(err, mailrecover.ErrUnavailable) || strings.Contains(err.Error(), secret) {
		t.Fatalf("build error got %v, want safe ErrUnavailable", err)
	}
}
