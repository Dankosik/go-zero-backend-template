package payrecover

import (
	"errors"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"

	"example.com/backend/examples/payments/provider"
)

var (
	ErrDenied         = errors.New("payment_recovery_denied")
	ErrIneligible     = errors.New("payment_recovery_ineligible")
	ErrRunning        = errors.New("payment_recovery_job_running")
	ErrConflict       = errors.New("payment_recovery_conflict")
	ErrOutcomeUnknown = errors.New("payment_recovery_outcome_unknown")
	ErrUnavailable    = errors.New("payment_recovery_unavailable")
)

const (
	ActionInspect          = "inspect"
	ActionRequeueInquiry   = "requeue_inquiry"
	ActionRetryPreDispatch = "retry_pre_dispatch"
	ActionConfirmSucceeded = "confirm_succeeded"
	ActionConfirmDeclined  = "confirm_declined"

	VerificationNone              = "none"
	VerificationProviderRetrieved = "provider_retrieved"
	VerificationOperatorAsserted  = "operator_asserted"

	JobStateMissing = "missing"
)

type Approval struct {
	ID                    string `json:"decision_id"`
	PaymentID             string `json:"payment_id"`
	Action                string `json:"action"`
	Actor                 string `json:"actor"`
	Reason                string `json:"reason"`
	DependentOutcome      string `json:"dependent_outcome,omitzero"`
	EvidenceRef           string `json:"evidence_ref,omitzero"`
	RiskAcknowledged      bool   `json:"risk_acknowledged,omitzero"`
	ExpectedStatus        string `json:"expected_status,omitzero"`
	ExpectedDispatchCount int64  `json:"expected_dispatch_count,omitzero"`
	ExpectedInquiryCount  int64  `json:"expected_inquiry_count,omitzero"`
	ExpectedJobState      string `json:"expected_job_state,omitzero"`
	ExpectedJobAttempt    int    `json:"expected_job_attempt,omitzero"`
	Budget                int64  `json:"budget,omitzero"`
	ProviderName          string `json:"provider_name,omitzero"`
	ProviderChargeID      string `json:"provider_charge_id,omitzero"`
	DeclineCode           string `json:"decline_code,omitzero"`
	RequireProviderCheck  bool   `json:"require_provider_check,omitzero"`
}

func (a Approval) Validate() error {
	if !validUUID(a.ID) || !validUUID(a.PaymentID) {
		return ErrDenied
	}
	if !cleanBounded(a.Actor, 128) || !cleanBounded(a.Reason, 512) {
		return ErrDenied
	}
	if !cleanOptional(a.DependentOutcome, 512) || !cleanOptional(a.EvidenceRef, 256) {
		return ErrDenied
	}
	if a.ExpectedDispatchCount < 0 || a.ExpectedInquiryCount < 0 || a.ExpectedJobAttempt < 0 || a.Budget < 0 {
		return ErrDenied
	}
	switch a.Action {
	case ActionInspect:
		return a.validateInspect()
	case ActionRequeueInquiry:
		return a.validateRequeueInquiry()
	case ActionRetryPreDispatch:
		return a.validateRetryPreDispatch()
	case ActionConfirmSucceeded:
		return a.validateConfirmSucceeded()
	case ActionConfirmDeclined:
		return a.validateConfirmDeclined()
	default:
		return ErrDenied
	}
}

func (a Approval) validateInspect() error {
	if a.DependentOutcome != "" || a.EvidenceRef != "" || a.RiskAcknowledged ||
		a.ExpectedStatus != "" || a.ExpectedDispatchCount != 0 || a.ExpectedInquiryCount != 0 ||
		a.ExpectedJobState != "" || a.ExpectedJobAttempt != 0 || a.Budget != 0 ||
		a.ProviderName != "" || a.ProviderChargeID != "" || a.DeclineCode != "" || a.RequireProviderCheck {
		return ErrDenied
	}
	return nil
}

func (a Approval) validateRequeueInquiry() error {
	if !isPostDispatchStatus(a.ExpectedStatus) ||
		a.ExpectedDispatchCount < 1 || !requeueableJobState(a.ExpectedJobState) || a.Budget <= 0 ||
		a.RiskAcknowledged || a.ProviderName != "" || a.ProviderChargeID != "" || a.DeclineCode != "" || a.RequireProviderCheck {
		return ErrDenied
	}
	return nil
}

func (a Approval) validateRetryPreDispatch() error {
	if (a.ExpectedStatus != "pending" && a.ExpectedStatus != "retryable") ||
		!requeueableJobState(a.ExpectedJobState) || a.Budget <= 0 ||
		a.RiskAcknowledged || a.ProviderName != "" || a.ProviderChargeID != "" || a.DeclineCode != "" || a.RequireProviderCheck {
		return ErrDenied
	}
	return nil
}

func (a Approval) validateConfirmSucceeded() error {
	if (!isPostDispatchStatus(a.ExpectedStatus) && a.ExpectedStatus != "succeeded") ||
		a.ExpectedDispatchCount < 1 || !nonRunningJobState(a.ExpectedJobState) ||
		!provider.ValidNameForOutcome(a.ProviderName) || !cleanBounded(a.ProviderChargeID, 256) ||
		(!a.RequireProviderCheck && strings.TrimSpace(a.EvidenceRef) == "") ||
		a.DeclineCode != "" || a.RiskAcknowledged || a.Budget != 0 {
		return ErrDenied
	}
	return nil
}

func (a Approval) validateConfirmDeclined() error {
	if (!isPostDispatchStatus(a.ExpectedStatus) && a.ExpectedStatus != "pending" && a.ExpectedStatus != "retryable" && a.ExpectedStatus != "declined") ||
		!nonRunningJobState(a.ExpectedJobState) ||
		!cleanBounded(a.DeclineCode, 64) || a.Budget != 0 {
		return ErrDenied
	}
	if a.RequireProviderCheck {
		if (a.ExpectedStatus == "pending" || a.ExpectedStatus == "retryable") ||
			!provider.ValidNameForOutcome(a.ProviderName) || !cleanBounded(a.ProviderChargeID, 256) {
			return ErrDenied
		}
		return nil
	}
	if strings.TrimSpace(a.EvidenceRef) == "" {
		return ErrDenied
	}
	if a.ProviderName != "" && !provider.ValidNameForOutcome(a.ProviderName) {
		return ErrDenied
	}
	if a.ProviderChargeID != "" && (!cleanBounded(a.ProviderChargeID, 256) || a.ProviderName == "") {
		return ErrDenied
	}
	return nil
}

func isPostDispatchStatus(s string) bool {
	switch s {
	case "uncertain", "processing", "dispatching", "reconciling", "needs_reconciliation":
		return true
	default:
		return false
	}
}

func requeueableJobState(s string) bool {
	switch s {
	case "cancelled", "discarded", "retryable", "scheduled", "pending":
		return true
	default:
		return false
	}
}

func nonRunningJobState(s string) bool {
	switch s {
	case "available", "cancelled", "completed", "discarded", "pending", "retryable", "scheduled", JobStateMissing:
		return true
	default:
		return false
	}
}

func validUUID(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id != uuid.Nil && id.String() == s
}

func cleanBounded(s string, maxLen int) bool {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" || len(s) > maxLen || trimmed != s {
		return false
	}
	return utf8.ValidString(s) && strings.IndexFunc(s, unicode.IsControl) < 0
}

func cleanOptional(s string, maxLen int) bool {
	if s == "" {
		return true
	}
	return len(s) <= maxLen && utf8.ValidString(s) && strings.IndexFunc(s, unicode.IsControl) < 0
}
