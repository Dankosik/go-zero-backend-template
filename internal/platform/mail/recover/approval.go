package mailrecover

import (
	"errors"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
)

var (
	ErrDenied         = errors.New("mail_recovery_denied")
	ErrIneligible     = errors.New("mail_recovery_ineligible")
	ErrRunning        = errors.New("mail_recovery_job_running")
	ErrConflict       = errors.New("mail_recovery_conflict")
	ErrOutcomeUnknown = errors.New("mail_recovery_outcome_unknown")
	ErrUnavailable    = errors.New("mail_recovery_unavailable")
)

const (
	ActionInspect         = "inspect"
	ActionRetry           = "retry"
	ActionRetryIdempotent = "retry_idempotent"
	ActionConfirmAccepted = "confirm_accepted"
	ActionDispose         = "dispose"
	ActionReissue         = "reissue"

	VerificationNone              = "none"
	VerificationProviderRetrieved = "provider_retrieved"
	VerificationOperatorAsserted  = "operator_asserted"

	JobStateMissing = "missing"
)

type Approval struct {
	ID                   string    `json:"decision_id"`
	DeliveryID           string    `json:"delivery_id"`
	Action               string    `json:"action"`
	Actor                string    `json:"actor"`
	Reason               string    `json:"reason"`
	DependentOutcome     string    `json:"dependent_outcome,omitzero"`
	EvidenceRef          string    `json:"evidence_ref,omitzero"`
	RiskAcknowledged     bool      `json:"risk_acknowledged,omitzero"`
	ExpectedStatus       string    `json:"expected_status,omitzero"`
	ExpectedAttempt      int64     `json:"expected_attempt_count,omitzero"`
	ExpectedJobState     string    `json:"expected_job_state,omitzero"`
	ExpectedJobAttempt   int       `json:"expected_job_attempt,omitzero"`
	Budget               int64     `json:"budget,omitzero"`
	ProviderName         string    `json:"provider_name,omitzero"`
	ProviderMessageID    string    `json:"provider_message_id,omitzero"`
	RequireProviderCheck bool      `json:"require_provider_check,omitzero"`
	ReissueTemplateVer   int64     `json:"reissue_template_version,omitzero"`
	ReissueSendBy        time.Time `json:"reissue_send_by,omitzero"`
}

func (a Approval) Validate() error {
	if !validUUID(a.ID) || !validUUID(a.DeliveryID) {
		return ErrDenied
	}
	if !cleanBounded(a.Actor, 1, 128) || !cleanBounded(a.Reason, 1, 512) {
		return ErrDenied
	}
	if !cleanOptional(a.DependentOutcome, 512) || !cleanOptional(a.EvidenceRef, 256) {
		return ErrDenied
	}
	if a.ExpectedAttempt < 0 || a.ExpectedJobAttempt < 0 || a.Budget < 0 || a.ReissueTemplateVer < 0 {
		return ErrDenied
	}
	switch a.Action {
	case ActionInspect:
		if a.DependentOutcome != "" || a.EvidenceRef != "" || a.RiskAcknowledged ||
			a.ExpectedStatus != "" || a.ExpectedAttempt != 0 || a.ExpectedJobState != "" || a.ExpectedJobAttempt != 0 ||
			a.Budget != 0 || a.ProviderName != "" || a.ProviderMessageID != "" || a.RequireProviderCheck ||
			a.ReissueTemplateVer != 0 || !a.ReissueSendBy.IsZero() {
			return ErrDenied
		}
		return nil
	case ActionRetry:
		if (a.ExpectedStatus != "pending" && a.ExpectedStatus != "retryable") ||
			!retryableJobState(a.ExpectedJobState) || a.Budget <= 0 ||
			a.RiskAcknowledged || a.ProviderName != "" || a.ProviderMessageID != "" || a.RequireProviderCheck ||
			a.ReissueTemplateVer != 0 || !a.ReissueSendBy.IsZero() {
			return ErrDenied
		}
		return nil
	case ActionRetryIdempotent:
		if (a.ExpectedStatus != "uncertain" && a.ExpectedStatus != "dispatching") ||
			a.ExpectedAttempt < 1 || a.ExpectedJobAttempt < 1 ||
			!retryableJobState(a.ExpectedJobState) || a.Budget <= 0 ||
			a.RiskAcknowledged || a.ProviderName != "" || a.ProviderMessageID != "" || a.RequireProviderCheck ||
			a.ReissueTemplateVer != 0 || !a.ReissueSendBy.IsZero() {
			return ErrDenied
		}
		return nil
	case ActionConfirmAccepted:
		if (a.ExpectedStatus != "uncertain" && a.ExpectedStatus != "dispatching" &&
			a.ExpectedStatus != "needs_reconciliation" && a.ExpectedStatus != "accepted") ||
			a.ExpectedAttempt < 1 || !nonRunningJobState(a.ExpectedJobState) ||
			!cleanBounded(a.ProviderName, 1, 64) || !cleanBounded(a.ProviderMessageID, 1, 256) ||
			(!a.RequireProviderCheck && strings.TrimSpace(a.EvidenceRef) == "") ||
			a.RiskAcknowledged || a.Budget != 0 || a.ReissueTemplateVer != 0 || !a.ReissueSendBy.IsZero() {
			return ErrDenied
		}
		return nil
	case ActionDispose:
		if (a.ExpectedStatus != "pending" && a.ExpectedStatus != "retryable" &&
			a.ExpectedStatus != "uncertain" && a.ExpectedStatus != "dispatching" &&
			a.ExpectedStatus != "failed_permanent" && a.ExpectedStatus != "needs_reconciliation") ||
			!disposableJobState(a.ExpectedJobState) ||
			strings.TrimSpace(a.DependentOutcome) == "" ||
			a.RiskAcknowledged || a.Budget != 0 || a.ProviderName != "" || a.ProviderMessageID != "" ||
			a.RequireProviderCheck || a.ReissueTemplateVer != 0 || !a.ReissueSendBy.IsZero() {
			return ErrDenied
		}
		return nil
	case ActionReissue:
		if (a.ExpectedStatus != "failed_permanent" && a.ExpectedStatus != "cancelled" &&
			a.ExpectedStatus != "needs_reconciliation" && a.ExpectedStatus != "uncertain" &&
			a.ExpectedStatus != "dispatching" && a.ExpectedStatus != "pending" && a.ExpectedStatus != "retryable") ||
			!nonRunningJobState(a.ExpectedJobState) ||
			strings.TrimSpace(a.DependentOutcome) == "" ||
			a.Budget != 0 || a.ProviderName != "" || a.ProviderMessageID != "" || a.RequireProviderCheck ||
			a.ReissueSendBy.IsZero() {
			return ErrDenied
		}
		if (a.ExpectedStatus == "uncertain" || a.ExpectedStatus == "dispatching" || a.ExpectedStatus == "needs_reconciliation") && !a.RiskAcknowledged {
			return ErrDenied
		}
		return nil
	default:
		return ErrDenied
	}
}

func retryableJobState(s string) bool {
	switch s {
	case "discarded", "retryable", "scheduled", "pending":
		return true
	default:
		return false
	}
}

func disposableJobState(s string) bool {
	switch s {
	case "cancelled", "discarded", "retryable", "scheduled", "available", "pending", JobStateMissing:
		return true
	default:
		return false
	}
}

func nonRunningJobState(s string) bool {
	return disposableJobState(s) || s == "completed"
}

func validUUID(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id != uuid.Nil && id.String() == s
}

func cleanBounded(s string, minLen, maxLen int) bool {
	trimmed := strings.TrimSpace(s)
	if len(trimmed) < minLen || len(s) > maxLen || trimmed != s {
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
