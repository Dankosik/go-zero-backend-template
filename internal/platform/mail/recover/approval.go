package mailrecover

import (
	"errors"
	"strings"
	"time"

	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/runtime/strict"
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
	if !strict.ValidUUID(a.ID) || !strict.ValidUUID(a.DeliveryID) {
		return ErrDenied
	}
	if !strict.CleanBounded(a.Actor, 128) || !strict.CleanBounded(a.Reason, 512) {
		return ErrDenied
	}
	if !strict.CleanOptional(a.DependentOutcome, 512) || !strict.CleanOptional(a.EvidenceRef, 256) {
		return ErrDenied
	}
	if a.ExpectedAttempt < 0 || a.ExpectedJobAttempt < 0 || a.Budget < 0 || a.ReissueTemplateVer < 0 {
		return ErrDenied
	}
	switch a.Action {
	case ActionInspect:
		return a.validateInspect()
	case ActionRetry:
		return a.validateRetry()
	case ActionRetryIdempotent:
		return a.validateRetryIdempotent()
	case ActionConfirmAccepted:
		return a.validateConfirmAccepted()
	case ActionDispose:
		return a.validateDispose()
	case ActionReissue:
		return a.validateReissue()
	default:
		return ErrDenied
	}
}

func (a Approval) validateInspect() error {
	if !a.ReissueSendBy.IsZero() {
		return ErrDenied
	}
	want := Approval{
		ID:            a.ID,
		DeliveryID:    a.DeliveryID,
		Action:        a.Action,
		Actor:         a.Actor,
		Reason:        a.Reason,
		ReissueSendBy: a.ReissueSendBy,
	}
	if a != want {
		return ErrDenied
	}
	return nil
}

func (a Approval) validateRetry() error {
	if !isPreDispatchStatus(a.ExpectedStatus) || !retryableJobState(rivertype.JobState(a.ExpectedJobState)) || a.Budget <= 0 {
		return ErrDenied
	}
	if a.RiskAcknowledged || a.hasProviderFields() || a.hasReissueFields() {
		return ErrDenied
	}
	return nil
}

func (a Approval) validateRetryIdempotent() error {
	if (a.ExpectedStatus != "uncertain" && a.ExpectedStatus != "dispatching") ||
		a.ExpectedAttempt < 1 || a.ExpectedJobAttempt < 1 ||
		!retryableJobState(rivertype.JobState(a.ExpectedJobState)) || a.Budget <= 0 {
		return ErrDenied
	}
	if a.RiskAcknowledged || a.hasProviderFields() || a.hasReissueFields() {
		return ErrDenied
	}
	return nil
}

func (a Approval) validateConfirmAccepted() error {
	if !isConfirmableStatus(a.ExpectedStatus) || a.ExpectedAttempt < 1 || !nonRunningJobState(a.ExpectedJobState) {
		return ErrDenied
	}
	if !strict.CleanBounded(a.ProviderName, 64) || !strict.CleanBounded(a.ProviderMessageID, 256) {
		return ErrDenied
	}
	if !a.RequireProviderCheck && strings.TrimSpace(a.EvidenceRef) == "" {
		return ErrDenied
	}
	if a.RiskAcknowledged || a.Budget != 0 || a.hasReissueFields() {
		return ErrDenied
	}
	return nil
}

func (a Approval) validateDispose() error {
	if !isDisposableStatus(a.ExpectedStatus) || !disposableJobState(a.ExpectedJobState) || strings.TrimSpace(a.DependentOutcome) == "" {
		return ErrDenied
	}
	if a.RiskAcknowledged || a.Budget != 0 || a.hasProviderFields() || a.hasReissueFields() {
		return ErrDenied
	}
	return nil
}

func (a Approval) validateReissue() error {
	if !isReissuableStatus(a.ExpectedStatus) || !nonRunningJobState(a.ExpectedJobState) ||
		strings.TrimSpace(a.DependentOutcome) == "" || a.ReissueSendBy.IsZero() {
		return ErrDenied
	}
	if a.Budget != 0 || a.hasProviderFields() {
		return ErrDenied
	}
	if isUncertainMailStatus(a.ExpectedStatus) && !a.RiskAcknowledged {
		return ErrDenied
	}
	return nil
}

func (a Approval) hasProviderFields() bool {
	return a.ProviderName != "" || a.ProviderMessageID != "" || a.RequireProviderCheck
}

func (a Approval) hasReissueFields() bool {
	return a.ReissueTemplateVer != 0 || !a.ReissueSendBy.IsZero()
}

func isPreDispatchStatus(s string) bool {
	return s == "pending" || s == "retryable"
}

func isUncertainMailStatus(s string) bool {
	switch s {
	case "uncertain", "dispatching", "needs_reconciliation":
		return true
	default:
		return false
	}
}

func isConfirmableStatus(s string) bool {
	return isUncertainMailStatus(s) || s == "accepted"
}

func isDisposableStatus(s string) bool {
	return isPreDispatchStatus(s) || isUncertainMailStatus(s) || s == "failed_permanent"
}

func isReissuableStatus(s string) bool {
	return isDisposableStatus(s) || s == "cancelled"
}

func retryableJobState(s rivertype.JobState) bool {
	switch s {
	case rivertype.JobStateDiscarded, rivertype.JobStateRetryable, rivertype.JobStateScheduled, rivertype.JobStatePending:
		return true
	default:
		return false
	}
}

func disposableJobState(s string) bool {
	if s == JobStateMissing {
		return true
	}
	switch rivertype.JobState(s) {
	case rivertype.JobStateCancelled, rivertype.JobStateDiscarded, rivertype.JobStateRetryable,
		rivertype.JobStateScheduled, rivertype.JobStateAvailable, rivertype.JobStatePending:
		return true
	default:
		return false
	}
}

func nonRunningJobState(s string) bool {
	return disposableJobState(s) || rivertype.JobState(s) == rivertype.JobStateCompleted
}
