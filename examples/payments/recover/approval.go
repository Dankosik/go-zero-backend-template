package payrecover

import (
	"errors"
	"strings"

	"github.com/riverqueue/river/rivertype"

	"example.com/backend/examples/payments/provider"
	"example.com/backend/internal/platform/runtime/strict"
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

type paymentStatus string

const (
	statusPending             paymentStatus = "pending"
	statusRetryable           paymentStatus = "retryable"
	statusDispatching         paymentStatus = "dispatching"
	statusReconciling         paymentStatus = "reconciling"
	statusUncertain           paymentStatus = "uncertain"
	statusProcessing          paymentStatus = "processing"
	statusSucceeded           paymentStatus = "succeeded"
	statusDeclined            paymentStatus = "declined"
	statusNeedsReconciliation paymentStatus = "needs_reconciliation"
)

func (s paymentStatus) isPreDispatch() bool {
	return s == statusPending || s == statusRetryable
}

func (s paymentStatus) isUncertain() bool {
	switch s {
	case statusDispatching, statusReconciling, statusUncertain, statusNeedsReconciliation:
		return true
	default:
		return false
	}
}

func (s paymentStatus) isPostDispatch() bool {
	return s.isUncertain() || s == statusProcessing
}

func (s paymentStatus) isTerminal() bool {
	return s == statusSucceeded || s == statusDeclined
}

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
	if !strict.ValidUUID(a.ID) || !strict.ValidUUID(a.PaymentID) {
		return ErrDenied
	}
	if !strict.CleanBounded(a.Actor, 128) || !strict.CleanBounded(a.Reason, 512) {
		return ErrDenied
	}
	if !strict.CleanOptional(a.DependentOutcome, 512) || !strict.CleanOptional(a.EvidenceRef, 256) {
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
	if a != (Approval{ID: a.ID, PaymentID: a.PaymentID, Action: a.Action, Actor: a.Actor, Reason: a.Reason}) {
		return ErrDenied
	}
	return nil
}

func (a Approval) validateRequeueInquiry() error {
	if !paymentStatus(a.ExpectedStatus).isPostDispatch() ||
		a.ExpectedDispatchCount < 1 || !requeueableJobState(rivertype.JobState(a.ExpectedJobState)) || a.Budget <= 0 ||
		a.RiskAcknowledged || a.ProviderName != "" || a.ProviderChargeID != "" || a.DeclineCode != "" || a.RequireProviderCheck {
		return ErrDenied
	}
	return nil
}

func (a Approval) validateRetryPreDispatch() error {
	if !paymentStatus(a.ExpectedStatus).isPreDispatch() ||
		!requeueableJobState(rivertype.JobState(a.ExpectedJobState)) || a.Budget <= 0 ||
		a.RiskAcknowledged || a.ProviderName != "" || a.ProviderChargeID != "" || a.DeclineCode != "" || a.RequireProviderCheck {
		return ErrDenied
	}
	return nil
}

func (a Approval) validateConfirmSucceeded() error {
	status := paymentStatus(a.ExpectedStatus)
	if (!status.isPostDispatch() && status != statusSucceeded) ||
		a.ExpectedDispatchCount < 1 || !nonRunningJobState(a.ExpectedJobState) ||
		!provider.ValidNameForOutcome(a.ProviderName) || !strict.CleanBounded(a.ProviderChargeID, provider.MaxProviderChargeIDBytes) ||
		(!a.RequireProviderCheck && strings.TrimSpace(a.EvidenceRef) == "") ||
		a.DeclineCode != "" || a.RiskAcknowledged || a.Budget != 0 {
		return ErrDenied
	}
	return nil
}

func (a Approval) validateConfirmDeclined() error {
	status := paymentStatus(a.ExpectedStatus)
	if (!status.isPostDispatch() && !status.isPreDispatch() && status != statusDeclined) ||
		!nonRunningJobState(a.ExpectedJobState) ||
		!strict.CleanBounded(a.DeclineCode, provider.MaxDeclineCodeBytes) || a.Budget != 0 {
		return ErrDenied
	}
	if a.RequireProviderCheck {
		if status.isPreDispatch() ||
			!provider.ValidNameForOutcome(a.ProviderName) || !strict.CleanBounded(a.ProviderChargeID, provider.MaxProviderChargeIDBytes) {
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
	if a.ProviderChargeID != "" && (!strict.CleanBounded(a.ProviderChargeID, provider.MaxProviderChargeIDBytes) || a.ProviderName == "") {
		return ErrDenied
	}
	return nil
}

func requeueableJobState(s rivertype.JobState) bool {
	switch s {
	case rivertype.JobStateCancelled, rivertype.JobStateDiscarded, rivertype.JobStateRetryable,
		rivertype.JobStateScheduled, rivertype.JobStatePending:
		return true
	default:
		return false
	}
}

func nonRunningJobState(s string) bool {
	if s == JobStateMissing {
		return true
	}
	switch rivertype.JobState(s) {
	case rivertype.JobStateAvailable, rivertype.JobStateCancelled, rivertype.JobStateCompleted,
		rivertype.JobStateDiscarded, rivertype.JobStatePending, rivertype.JobStateRetryable, rivertype.JobStateScheduled:
		return true
	default:
		return false
	}
}
