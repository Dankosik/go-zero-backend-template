package payrecover

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"slices"
	"strings"
	"time"
	"uuid"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river/rivertype"

	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/provider"
	payworker "example.com/backend/examples/payments/worker"
	jobenqueue "example.com/backend/internal/platform/jobs/enqueue"
	jobrepair "example.com/backend/internal/platform/jobs/repair"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/strict"
)

const defaultDispatchSettleWait = 15 * time.Second

type Handler struct {
	Provider           provider.Provider
	Verify             func(ctx context.Context, paymentID, providerChargeID string) (provider.VerifiedCharge, error)
	OnSettledTx        payworker.OnSettledTx
	CheckAccess        func(ctx context.Context, pool *pgxpool.Pool) error
	DispatchSettleWait time.Duration
}

type DecisionRecord struct {
	DecisionID         string    `json:"decision_id"`
	Action             string    `json:"action"`
	Actor              string    `json:"actor"`
	Reason             string    `json:"reason"`
	DependentOutcome   string    `json:"dependent_outcome,omitzero"`
	EvidenceRef        string    `json:"evidence_ref,omitzero"`
	RiskAcknowledged   bool      `json:"risk_acknowledged,omitzero"`
	PriorStatus        string    `json:"prior_status"`
	PriorJobState      string    `json:"prior_job_state"`
	PriorDispatchCount int64     `json:"prior_dispatch_count"`
	PriorInquiryCount  int64     `json:"prior_inquiry_count"`
	PriorJobAttempt    int       `json:"prior_job_attempt"`
	ProviderName       string    `json:"provider_name,omitzero"`
	ProviderChargeID   string    `json:"provider_charge_id,omitzero"`
	DeclineCode        string    `json:"decline_code,omitzero"`
	VerificationMode   string    `json:"verification_mode,omitzero"`
	DecidedAt          time.Time `json:"decided_at"`
}

type Report struct {
	PaymentID          string           `json:"payment_id"`
	TenantID           string           `json:"tenant_id"`
	ReservationID      string           `json:"reservation_id"`
	OrderID            string           `json:"order_id,omitzero"`
	AmountMinor        int64            `json:"amount_minor"`
	Currency           string           `json:"currency"`
	PayBy              time.Time        `json:"pay_by"`
	Status             string           `json:"status"`
	DedupeScope        string           `json:"dedupe_scope,omitzero"`
	DispatchCount      int64            `json:"dispatch_count"`
	InquiryCount       int64            `json:"inquiry_count"`
	FirstDispatchedAt  *time.Time       `json:"first_dispatched_at,omitzero"`
	LastDispatchedAt   *time.Time       `json:"last_dispatched_at,omitzero"`
	LastInquiredAt     *time.Time       `json:"last_inquired_at,omitzero"`
	UncertainSince     *time.Time       `json:"uncertain_since,omitzero"`
	NotFoundSince      *time.Time       `json:"not_found_since,omitzero"`
	HadUncertain       bool             `json:"had_uncertain"`
	WithinPayWindow    bool             `json:"within_pay_window"`
	WithinDedupeWindow *bool            `json:"within_dedupe_window,omitzero"`
	ScopeMatches       *bool            `json:"scope_matches,omitzero"`
	ProviderName       string           `json:"provider_name,omitzero"`
	ProviderChargeID   string           `json:"provider_charge_id,omitzero"`
	DeclineCode        string           `json:"decline_code,omitzero"`
	EvidenceSource     string           `json:"evidence_source,omitzero"`
	OutcomeEventID     string           `json:"outcome_event_id,omitzero"`
	LastErrorCode      string           `json:"last_error_code,omitzero"`
	RiverJobID         int64            `json:"river_job_id,omitzero"`
	JobState           string           `json:"job_state"`
	JobAttempt         int              `json:"job_attempt"`
	JobMaxAttempts     int              `json:"job_max_attempts"`
	JobCount           int              `json:"job_count"`
	OpRef              string           `json:"op_ref,omitzero"`
	OperatorRequeues   int64            `json:"operator_requeues"`
	Closed             bool             `json:"closed"`
	AlreadyApplied     bool             `json:"already_applied,omitzero"`
	Decisions          []DecisionRecord `json:"decisions,omitzero"`
}

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if pool == nil {
		return jobenqueue.ErrAccess
	}
	if err := payworker.CheckAccess(ctx, pool); err != nil {
		return err
	}
	var ok bool
	err := pool.QueryRow(ctx, `SELECT has_table_privilege('app.payment_recovery', 'SELECT')
		AND has_table_privilege('app.payment_recovery', 'INSERT')
		AND has_table_privilege('app.river_job', 'SELECT')
		AND (SELECT bool_and(has_column_privilege('app.river_job', col, 'UPDATE'))
			FROM unnest(ARRAY['finalized_at','max_attempts','metadata','scheduled_at','state']) AS col)`).Scan(&ok)
	if err != nil || !ok {
		return jobenqueue.ErrAccess
	}
	return nil
}

type paymentRow struct {
	paymentID         string
	TenantID          string     `db:"tenant_id"`
	PrincipalID       string     `db:"principal_id"`
	ReservationID     string     `db:"reservation_id"`
	OrderID           *string    `db:"order_id"`
	AmountMinor       int64      `db:"amount_minor"`
	Currency          string     `db:"currency"`
	PayBy             time.Time  `db:"pay_by"`
	Status            string     `db:"status"`
	DedupeScope       *string    `db:"dedupe_scope"`
	ActiveAttemptID   *string    `db:"active_attempt_id"`
	DispatchCount     int64      `db:"dispatch_count"`
	InquiryCount      int64      `db:"inquiry_count"`
	FirstDispatchedAt *time.Time `db:"first_dispatched_at"`
	LastDispatchedAt  *time.Time `db:"last_dispatched_at"`
	LastInquiredAt    *time.Time `db:"last_inquired_at"`
	UncertainSince    *time.Time `db:"uncertain_since"`
	NotFoundSince     *time.Time `db:"not_found_since"`
	ProviderName      *string    `db:"provider_name"`
	ProviderChargeID  *string    `db:"provider_charge_id"`
	DeclineCode       *string    `db:"decline_code"`
	EvidenceSource    *string    `db:"evidence_source"`
	OutcomeEventID    *string    `db:"outcome_event_id"`
	LastErrorCode     *string    `db:"last_error_code"`
	RiverJobID        *int64     `db:"river_job_id"`
	CreatedAt         time.Time  `db:"created_at"`
	FinalizedAt       *time.Time `db:"finalized_at"`
	DBNow             time.Time  `db:"db_now"`
}

func (p paymentRow) hadUncertain() bool {
	return p.Status == "dispatching" || p.Status == "reconciling" || p.Status == "uncertain" || p.Status == "needs_reconciliation" || p.UncertainSince != nil
}

func (p paymentRow) effectiveUncertain() (time.Time, bool) {
	if ts := cmp.Or(p.UncertainSince, p.LastDispatchedAt, p.FirstDispatchedAt); ts != nil {
		return *ts, true
	}
	return time.Time{}, false
}

type jobRow struct {
	ID          int64              `db:"id"`
	State       rivertype.JobState `db:"state"`
	Attempt     int                `db:"attempt"`
	MaxAttempts int                `db:"max_attempts"`
	Metadata    []byte             `db:"metadata"`
}

func (j jobRow) opRef() string {
	if len(j.Metadata) == 0 {
		return ""
	}
	var meta struct {
		OpRef string `json:"op_ref"`
	}
	if json.Unmarshal(j.Metadata, &meta) != nil {
		return ""
	}
	return meta.OpRef
}

type priorSummary struct {
	records          []DecisionRecord
	operatorRequeues int64
}

func Inspect(ctx context.Context, pool *pgxpool.Pool, paymentID string, h Handler) (Report, error) {
	if pool == nil || h.DispatchSettleWait < 0 {
		return Report{}, ErrUnavailable
	}
	if !strict.ValidUUID(paymentID) {
		return Report{}, ErrDenied
	}
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		return Report{}, ErrUnavailable
	}
	defer func() { _ = postgres.Rollback(ctx, tx) }()

	p, err := loadPayment(ctx, tx, paymentID, false)
	if errors.Is(err, pgx.ErrNoRows) {
		return Report{}, ErrIneligible
	}
	if err != nil {
		return Report{}, ErrUnavailable
	}
	jobs, primary, err := loadJobs(ctx, tx, paymentID, p.RiverJobID, false)
	if err != nil {
		return Report{}, ErrUnavailable
	}
	prior, err := loadDecisions(ctx, tx, paymentID)
	if err != nil {
		return Report{}, ErrUnavailable
	}
	rep := buildReport(p, primary, len(jobs), prior)
	populateDiagnostics(p, h, &rep)
	return rep, nil
}

func Run(ctx context.Context, pool *pgxpool.Pool, a Approval, h Handler) (Report, error) {
	if err := a.Validate(); err != nil {
		return Report{}, err
	}
	if pool == nil || h.DispatchSettleWait < 0 {
		return Report{}, ErrUnavailable
	}
	if a.Action == ActionInspect {
		return Inspect(ctx, pool, a.PaymentID, h)
	}
	if (a.Action == ActionConfirmSucceeded || a.Action == ActionConfirmDeclined) && a.RequireProviderCheck && h.Verify == nil {
		return Report{}, ErrUnavailable
	}

	replay, err := readDecision(ctx, pool, a, h)
	if err != nil || replay.AlreadyApplied {
		return replay, err
	}

	verified, err := verifyProviderOutcome(ctx, a, h)
	if err != nil {
		return Report{}, err
	}

	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return Report{}, ErrUnavailable
	}
	defer func() { _ = postgres.Rollback(ctx, tx) }()

	if _, err := tx.Exec(ctx, `SELECT set_config('lock_timeout', '1s', true), set_config('statement_timeout', '1s', true)`); err != nil {
		return Report{}, ErrUnavailable
	}

	p, err := loadLockedPayment(ctx, tx, a)
	if err != nil {
		return Report{}, err
	}
	if rep, done, err := replayDecisionInTx(ctx, tx, a, p, h); err != nil || done {
		return rep, err
	}

	jobs, primary, err := loadJobs(ctx, tx, a.PaymentID, p.RiverJobID, true)
	if err != nil {
		return Report{}, ErrUnavailable
	}
	if slices.ContainsFunc(jobs, func(j jobRow) bool { return j.State == rivertype.JobStateRunning }) {
		return Report{}, ErrRunning
	}
	prior, err := loadDecisions(ctx, tx, a.PaymentID)
	if err != nil {
		return Report{}, ErrUnavailable
	}

	if rep, done, err := replayTerminalPayment(a, p, jobs, primary, prior, verified, h); err != nil || done {
		return rep, err
	}

	jobID, jobState, jobAttempt := primaryJobSnapshot(primary)
	if p.Status != a.ExpectedStatus || p.DispatchCount != a.ExpectedDispatchCount ||
		p.InquiryCount != a.ExpectedInquiryCount || jobState != a.ExpectedJobState || jobAttempt != a.ExpectedJobAttempt {
		return Report{}, ErrIneligible
	}

	verificationMode, err := applyPaymentAction(ctx, tx, p, jobs, primary, prior, a, verified, h)
	if err != nil {
		return Report{}, err
	}
	if err := insertDecision(ctx, tx, a, p, jobID, jobState, jobAttempt, verificationMode); err != nil {
		return Report{}, mapWriteError(err)
	}
	return commitAndBuildReport(ctx, tx, a.PaymentID, h)
}

func verifyProviderOutcome(ctx context.Context, a Approval, h Handler) (provider.VerifiedCharge, error) {
	if (a.Action != ActionConfirmSucceeded && a.Action != ActionConfirmDeclined) || !a.RequireProviderCheck {
		return provider.VerifiedCharge{}, nil
	}
	verified, err := h.Verify(ctx, a.PaymentID, a.ProviderChargeID)
	if err != nil {
		if errors.Is(err, payenqueue.ErrRejected) || errors.Is(err, payenqueue.ErrConflict) || errors.Is(err, ErrIneligible) {
			return provider.VerifiedCharge{}, ErrIneligible
		}
		return provider.VerifiedCharge{}, ErrUnavailable
	}
	if verified.ProviderChargeID != a.ProviderChargeID ||
		verified.ProviderName != a.ProviderName ||
		verified.MerchantRef != a.PaymentID ||
		strings.TrimSpace(verified.DedupeScope) == "" {
		return provider.VerifiedCharge{}, ErrIneligible
	}
	if a.Action == ActionConfirmSucceeded && verified.Status != provider.StatusSucceeded {
		return provider.VerifiedCharge{}, ErrIneligible
	}
	if a.Action == ActionConfirmDeclined && (verified.Status != provider.StatusDeclined || verified.DeclineCode != a.DeclineCode) {
		return provider.VerifiedCharge{}, ErrIneligible
	}
	return verified, nil
}

func loadLockedPayment(ctx context.Context, tx pgx.Tx, a Approval) (paymentRow, error) {
	p, err := loadPayment(ctx, tx, a.PaymentID, true)
	if errors.Is(err, pgx.ErrNoRows) {
		_, found, lookupErr := loadDecisionByID(ctx, tx, a.ID)
		if lookupErr != nil {
			return paymentRow{}, ErrUnavailable
		}
		if found {
			return paymentRow{}, ErrConflict
		}
		return paymentRow{}, ErrIneligible
	}
	if err != nil {
		return paymentRow{}, ErrUnavailable
	}
	return p, nil
}

func replayDecisionInTx(ctx context.Context, tx pgx.Tx, a Approval, p paymentRow, h Handler) (Report, bool, error) {
	existing, found, err := loadDecisionByID(ctx, tx, a.ID)
	if err != nil {
		return Report{}, false, ErrUnavailable
	}
	if !found {
		return Report{}, false, nil
	}
	if !sameDecision(existing, a) {
		return Report{}, false, ErrConflict
	}
	jobs, primary, err := loadJobs(ctx, tx, a.PaymentID, p.RiverJobID, false)
	if err != nil {
		return Report{}, false, ErrUnavailable
	}
	prior, err := loadDecisions(ctx, tx, a.PaymentID)
	if err != nil {
		return Report{}, false, ErrUnavailable
	}
	rep := buildReport(p, primary, len(jobs), prior)
	populateDiagnostics(p, h, &rep)
	rep.AlreadyApplied = true
	return rep, true, nil
}

func replayTerminalPayment(a Approval, p paymentRow, jobs []jobRow, primary *jobRow, prior priorSummary, verified provider.VerifiedCharge, h Handler) (Report, bool, error) {
	if a.Action == ActionConfirmSucceeded && p.Status == "succeeded" {
		if p.ProviderChargeID != nil && *p.ProviderChargeID == a.ProviderChargeID &&
			(p.ProviderName == nil || *p.ProviderName == a.ProviderName) &&
			(!a.RequireProviderCheck || (p.DedupeScope != nil && *p.DedupeScope == verified.DedupeScope)) {
			rep := buildReport(p, primary, len(jobs), prior)
			populateDiagnostics(p, h, &rep)
			rep.AlreadyApplied = true
			return rep, true, nil
		}
		return Report{}, false, ErrConflict
	}
	if a.Action == ActionConfirmDeclined && p.Status == "declined" {
		if p.DeclineCode != nil && *p.DeclineCode == a.DeclineCode &&
			sameOptionalString(p.ProviderName, a.ProviderName) &&
			sameOptionalString(p.ProviderChargeID, a.ProviderChargeID) &&
			(!a.RequireProviderCheck || (p.DedupeScope != nil && *p.DedupeScope == verified.DedupeScope)) {
			rep := buildReport(p, primary, len(jobs), prior)
			populateDiagnostics(p, h, &rep)
			rep.AlreadyApplied = true
			return rep, true, nil
		}
		return Report{}, false, ErrConflict
	}
	return Report{}, false, nil
}

func primaryJobSnapshot(primary *jobRow) (*int64, string, int) {
	if primary == nil {
		return nil, JobStateMissing, 0
	}
	return new(primary.ID), string(primary.State), primary.Attempt
}

func applyPaymentAction(ctx context.Context, tx pgx.Tx, p paymentRow, jobs []jobRow, primary *jobRow, prior priorSummary, a Approval, verified provider.VerifiedCharge, h Handler) (string, error) {
	settleWait := cmp.Or(h.DispatchSettleWait, defaultDispatchSettleWait)
	switch a.Action {
	case ActionRequeueInquiry:
		return VerificationNone, applyRequeueInquiry(ctx, tx, p, jobs, primary, prior, a, h, settleWait)
	case ActionRetryPreDispatch:
		return VerificationNone, applyRetryPreDispatch(ctx, tx, p, jobs, primary, prior, a)
	case ActionConfirmSucceeded:
		return applyConfirmSucceeded(ctx, tx, p, jobs, a, verified, h, settleWait)
	case ActionConfirmDeclined:
		return applyConfirmDeclined(ctx, tx, p, jobs, a, verified, h, settleWait)
	default:
		return "", ErrDenied
	}
}

func commitAndBuildReport(ctx context.Context, tx pgx.Tx, paymentID string, h Handler) (Report, error) {
	updated, err := loadPayment(ctx, tx, paymentID, false)
	if err != nil {
		return Report{}, ErrUnavailable
	}
	updatedJobs, updatedPrimary, err := loadJobs(ctx, tx, paymentID, updated.RiverJobID, false)
	if err != nil {
		return Report{}, ErrUnavailable
	}
	updatedPrior, err := loadDecisions(ctx, tx, paymentID)
	if err != nil {
		return Report{}, ErrUnavailable
	}
	if err := postgres.Commit(ctx, tx); err != nil {
		if errors.Is(err, postgres.ErrCommitUnknown) {
			return Report{}, ErrOutcomeUnknown
		}
		return Report{}, mapWriteError(err)
	}
	rep := buildReport(updated, updatedPrimary, len(updatedJobs), updatedPrior)
	populateDiagnostics(updated, h, &rep)
	return rep, nil
}

func readDecision(ctx context.Context, pool *pgxpool.Pool, a Approval, h Handler) (Report, error) {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		return Report{}, ErrUnavailable
	}
	defer func() { _ = postgres.Rollback(ctx, tx) }()

	if _, err := tx.Exec(ctx, `SELECT set_config('statement_timeout', '1s', true)`); err != nil {
		return Report{}, ErrUnavailable
	}
	existing, found, err := loadDecisionByID(ctx, tx, a.ID)
	if err != nil {
		return Report{}, ErrUnavailable
	}
	if !found {
		return Report{}, nil
	}
	if !sameDecision(existing, a) {
		return Report{}, ErrConflict
	}
	p, err := loadPayment(ctx, tx, a.PaymentID, false)
	if err != nil {
		return Report{}, ErrUnavailable
	}
	jobs, primary, err := loadJobs(ctx, tx, a.PaymentID, p.RiverJobID, false)
	if err != nil {
		return Report{}, ErrUnavailable
	}
	prior, err := loadDecisions(ctx, tx, a.PaymentID)
	if err != nil {
		return Report{}, ErrUnavailable
	}
	rep := buildReport(p, primary, len(jobs), prior)
	populateDiagnostics(p, h, &rep)
	rep.AlreadyApplied = true
	return rep, nil
}

func hasConflictingSiblingJob(jobs []jobRow, primaryID int64) bool {
	for _, j := range jobs {
		if j.ID == primaryID {
			continue
		}
		switch j.State {
		case rivertype.JobStateAvailable, rivertype.JobStateRetryable, rivertype.JobStateScheduled,
			rivertype.JobStatePending, rivertype.JobStateRunning, rivertype.JobStateCompleted:
			return true
		case rivertype.JobStateCancelled, rivertype.JobStateDiscarded:
		}
	}
	return false
}

func applyRequeueInquiry(ctx context.Context, tx pgx.Tx, p paymentRow, jobs []jobRow, primary *jobRow, prior priorSummary, a Approval, h Handler, settleWait time.Duration) error {
	if !p.hadUncertain() && p.Status != "processing" {
		return ErrIneligible
	}
	if primary == nil || !requeueableJobState(primary.State) {
		return ErrIneligible
	}
	if hasConflictingSiblingJob(jobs, primary.ID) {
		return ErrConflict
	}
	if err := checkDispatchSettled(p, settleWait); err != nil {
		return err
	}
	if prior.operatorRequeues >= a.Budget {
		return ErrIneligible
	}
	if p.ProviderChargeID == nil || *p.ProviderChargeID == "" {
		if h.Provider == nil {
			return ErrIneligible
		}
		caps := h.Provider.Capabilities()
		if !caps.LookupByReference || p.DedupeScope == nil || *p.DedupeScope == "" || *p.DedupeScope != caps.DedupeScope {
			return ErrIneligible
		}
	} else if h.Provider != nil && p.DedupeScope != nil && *p.DedupeScope != "" {
		if *p.DedupeScope != payworker.EffectiveScope(h.Provider.Capabilities()) {
			return ErrIneligible
		}
	}
	nextStatus := "uncertain"
	if p.ProviderChargeID != nil && *p.ProviderChargeID != "" {
		nextStatus = "processing"
	}
	if _, err := tx.Exec(ctx, `UPDATE app.payments
		SET status = $2,
			active_attempt_id = NULL,
			uncertain_since = CASE WHEN $2 = 'uncertain' THEN COALESCE(uncertain_since, last_dispatched_at, first_dispatched_at, clock_timestamp()) ELSE uncertain_since END,
			not_found_since = NULL,
			finalized_at = NULL
		WHERE payment_id = $1`, p.paymentID, nextStatus); err != nil {
		return mapWriteError(err)
	}
	retried, err := retryRiverJob(ctx, tx, primary)
	if err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `UPDATE app.river_job SET max_attempts = $2 WHERE id = $1 AND attempt = $3`, retried.ID, retried.Attempt+1, retried.Attempt)
	if err != nil {
		return mapWriteError(err)
	}
	if tag.RowsAffected() != 1 {
		return ErrIneligible
	}
	return nil
}

func applyRetryPreDispatch(ctx context.Context, tx pgx.Tx, p paymentRow, jobs []jobRow, primary *jobRow, prior priorSummary, a Approval) error {
	if (p.Status != "pending" && p.Status != "retryable") || p.hadUncertain() {
		return ErrIneligible
	}
	if primary == nil || !requeueableJobState(primary.State) {
		return ErrIneligible
	}
	if hasConflictingSiblingJob(jobs, primary.ID) {
		return ErrConflict
	}
	expiredRetry := p.Status == "retryable" && p.DispatchCount > 0 && p.ProviderChargeID == nil
	if prior.operatorRequeues >= a.Budget || (!p.DBNow.Before(p.PayBy) && !expiredRetry) {
		return ErrIneligible
	}
	_, err := retryRiverJob(ctx, tx, primary)
	return err
}

func confirmationEvidence(p paymentRow, a Approval, verified provider.VerifiedCharge) (verificationMode, evidenceSource string, err error) {
	if !a.RequireProviderCheck {
		if a.Action == ActionConfirmDeclined && (p.Status == "pending" || p.Status == "retryable") &&
			p.DispatchCount == 0 && p.UncertainSince == nil && p.ProviderChargeID == nil &&
			a.ProviderChargeID == "" && a.ProviderName == "" {
			return VerificationOperatorAsserted, payworker.EvidenceOperatorAsserted, nil
		}
		return "", "", ErrIneligible
	}
	if verified.ByReference && (p.ProviderChargeID == nil || *p.ProviderChargeID != verified.ProviderChargeID) {
		return "", "", ErrIneligible
	}
	if p.DedupeScope == nil || *p.DedupeScope != verified.DedupeScope ||
		verified.AmountMinor != p.AmountMinor || verified.Currency != p.Currency {
		return "", "", ErrIneligible
	}
	return VerificationProviderRetrieved, payworker.EvidenceOperatorVerified, nil
}

func applyConfirmSucceeded(ctx context.Context, tx pgx.Tx, p paymentRow, jobs []jobRow, a Approval, verified provider.VerifiedCharge, h Handler, settleWait time.Duration) (string, error) {
	if p.Status == "succeeded" || p.Status == "declined" || p.Status == "pending" || p.Status == "retryable" {
		return VerificationNone, ErrIneligible
	}
	if err := checkDispatchSettled(p, settleWait); err != nil {
		return VerificationNone, err
	}
	if p.ProviderChargeID != nil && *p.ProviderChargeID != "" && *p.ProviderChargeID != a.ProviderChargeID {
		return VerificationNone, ErrConflict
	}
	if p.ProviderName != nil && *p.ProviderName != "" && *p.ProviderName != a.ProviderName {
		return VerificationNone, ErrConflict
	}
	mode, evidenceSource, err := confirmationEvidence(p, a, verified)
	if err != nil {
		return VerificationNone, err
	}
	eventID := uuid.NewV7()
	var decidedAt time.Time
	err = tx.QueryRow(ctx, `UPDATE app.payments
		SET status = 'succeeded',
			payment_token = NULL,
			active_attempt_id = NULL,
			provider_name = $2,
			provider_charge_id = $3,
			decline_code = NULL,
			evidence_source = $4,
			outcome_event_id = $5,
			last_error_code = NULL,
			finalized_at = clock_timestamp()
		WHERE payment_id = $1
		RETURNING finalized_at`,
		p.paymentID, a.ProviderName, a.ProviderChargeID, evidenceSource, eventID).Scan(&decidedAt)
	if err != nil {
		return VerificationNone, mapWriteError(err)
	}
	if h.OnSettledTx != nil {
		orderID := ""
		if p.OrderID != nil {
			orderID = *p.OrderID
		}
		if err := h.OnSettledTx(ctx, tx, payworker.Outcome{
			EventID:          eventID.String(),
			TenantID:         p.TenantID,
			PaymentID:        p.paymentID,
			ReservationID:    p.ReservationID,
			OrderID:          orderID,
			Status:           provider.StatusSucceeded,
			ProviderName:     a.ProviderName,
			ProviderChargeID: a.ProviderChargeID,
			EvidenceSource:   evidenceSource,
			DecidedAt:        decidedAt.UTC(),
		}); err != nil {
			return VerificationNone, ErrUnavailable
		}
	}
	if err := cancelOpenJobs(ctx, tx, jobs); err != nil {
		return VerificationNone, err
	}
	return mode, nil
}

func applyConfirmDeclined(ctx context.Context, tx pgx.Tx, p paymentRow, jobs []jobRow, a Approval, verified provider.VerifiedCharge, h Handler, settleWait time.Duration) (string, error) {
	if p.Status == "succeeded" || p.Status == "declined" {
		return VerificationNone, ErrIneligible
	}
	if (p.Status == "pending" || p.Status == "retryable") && a.RequireProviderCheck {
		return VerificationNone, ErrIneligible
	}
	if err := checkDispatchSettled(p, settleWait); err != nil {
		return VerificationNone, err
	}
	if p.ProviderChargeID != nil && *p.ProviderChargeID != "" && a.ProviderChargeID != "" && *p.ProviderChargeID != a.ProviderChargeID {
		return VerificationNone, ErrConflict
	}
	if p.ProviderName != nil && *p.ProviderName != "" && a.ProviderName != "" && *p.ProviderName != a.ProviderName {
		return VerificationNone, ErrConflict
	}
	mode, evidenceSource, err := confirmationEvidence(p, a, verified)
	if err != nil {
		return VerificationNone, err
	}
	eventID := uuid.NewV7()
	var provNameArg, provChargeArg *string
	if a.ProviderName != "" {
		provNameArg = new(a.ProviderName)
	}
	if a.ProviderChargeID != "" {
		provChargeArg = new(a.ProviderChargeID)
	}
	var (
		resolvedProvName   string
		resolvedProvCharge string
		decidedAt          time.Time
	)
	err = tx.QueryRow(ctx, `UPDATE app.payments
		SET status = 'declined',
			payment_token = NULL,
			active_attempt_id = NULL,
			provider_name = COALESCE($2, provider_name),
			provider_charge_id = COALESCE($3, provider_charge_id),
			decline_code = $4,
			evidence_source = $5,
			outcome_event_id = $6,
			last_error_code = NULL,
			finalized_at = clock_timestamp()
		WHERE payment_id = $1
		RETURNING COALESCE(provider_name, ''), COALESCE(provider_charge_id, ''), finalized_at`,
		p.paymentID, provNameArg, provChargeArg, a.DeclineCode, evidenceSource, eventID).Scan(&resolvedProvName, &resolvedProvCharge, &decidedAt)
	if err != nil {
		return VerificationNone, mapWriteError(err)
	}
	if h.OnSettledTx != nil {
		orderID := ""
		if p.OrderID != nil {
			orderID = *p.OrderID
		}
		if err := h.OnSettledTx(ctx, tx, payworker.Outcome{
			EventID:          eventID.String(),
			TenantID:         p.TenantID,
			PaymentID:        p.paymentID,
			ReservationID:    p.ReservationID,
			OrderID:          orderID,
			Status:           provider.StatusDeclined,
			ProviderName:     resolvedProvName,
			ProviderChargeID: resolvedProvCharge,
			DeclineCode:      a.DeclineCode,
			EvidenceSource:   evidenceSource,
			DecidedAt:        decidedAt.UTC(),
		}); err != nil {
			return VerificationNone, ErrUnavailable
		}
	}
	if err := cancelOpenJobs(ctx, tx, jobs); err != nil {
		return VerificationNone, err
	}
	return mode, nil
}

func sameOptionalString(saved *string, want string) bool {
	if saved == nil || *saved == "" {
		return want == ""
	}
	return *saved == want
}

func checkDispatchSettled(p paymentRow, settleWait time.Duration) error {
	if p.Status != "dispatching" && p.Status != "reconciling" && p.Status != "uncertain" && p.Status != "needs_reconciliation" {
		return nil
	}
	if p.Status == "dispatching" && p.LastDispatchedAt == nil {
		return ErrRunning
	}
	if p.LastDispatchedAt != nil && p.DBNow.Sub(*p.LastDispatchedAt) < settleWait {
		return ErrRunning
	}
	return nil
}

func retryRiverJob(ctx context.Context, tx pgx.Tx, primary *jobRow) (*rivertype.JobRow, error) {
	client, err := jobenqueue.NewInserter()
	if err != nil {
		return nil, ErrUnavailable
	}
	retried, err := jobrepair.RetryTx(ctx, tx, client, jobrepair.Target{
		ID:      primary.ID,
		Kind:    payenqueue.Kind,
		Queue:   payenqueue.Queue,
		Attempt: primary.Attempt,
	})
	switch {
	case err == nil:
		return retried, nil
	case errors.Is(err, jobrepair.ErrRunning):
		return nil, ErrRunning
	case errors.Is(err, jobrepair.ErrNotFound), errors.Is(err, jobrepair.ErrMismatch):
		return nil, ErrIneligible
	default:
		return nil, ErrUnavailable
	}
}

func cancelOpenJobs(ctx context.Context, tx pgx.Tx, jobs []jobRow) error {
	var open []int64
	for _, j := range jobs {
		switch j.State {
		case rivertype.JobStateAvailable, rivertype.JobStateRetryable, rivertype.JobStateScheduled, rivertype.JobStatePending:
			open = append(open, j.ID)
		case rivertype.JobStateRunning:
			return ErrRunning
		case rivertype.JobStateCancelled, rivertype.JobStateCompleted, rivertype.JobStateDiscarded:
		}
	}
	if len(open) == 0 {
		return nil
	}
	client, err := jobenqueue.NewInserter()
	if err != nil {
		return ErrUnavailable
	}
	for _, id := range open {
		cancelled, err := client.JobCancelTx(ctx, tx, id)
		if errors.Is(err, rivertype.ErrNotFound) {
			continue
		}
		if err != nil {
			return ErrUnavailable
		}
		if cancelled.State == rivertype.JobStateRunning {
			return ErrRunning
		}
	}
	return nil
}

func loadPayment(ctx context.Context, tx pgx.Tx, paymentID string, forUpdate bool) (paymentRow, error) {
	query := `SELECT tenant_id::text, principal_id::text, reservation_id::text, order_id::text, amount_minor, currency,
		pay_by, status, dedupe_scope, active_attempt_id::text, dispatch_count, inquiry_count,
		first_dispatched_at, last_dispatched_at, last_inquired_at, uncertain_since, not_found_since,
		provider_name, provider_charge_id, decline_code, evidence_source, outcome_event_id::text,
		last_error_code, river_job_id, created_at, finalized_at, clock_timestamp() AS db_now
		FROM app.payments
		WHERE payment_id = $1`
	if forUpdate {
		query += ` FOR UPDATE`
	}
	rows, err := tx.Query(ctx, query, paymentID)
	if err != nil {
		return paymentRow{}, err
	}
	p, err := pgx.CollectOneRow(rows, pgx.RowToStructByName[paymentRow])
	if err != nil {
		return paymentRow{}, err
	}
	p.paymentID = paymentID
	return p, nil
}

func loadJobs(ctx context.Context, tx pgx.Tx, paymentID string, recordedJobID *int64, forUpdate bool) ([]jobRow, *jobRow, error) {
	query := `SELECT id, state::text, attempt, max_attempts, metadata
		FROM app.river_job
		WHERE kind = $1 AND queue = $2 AND args @> jsonb_build_object('payment_id', $3::text)
		ORDER BY id ASC`
	if forUpdate {
		query += ` FOR UPDATE`
	}
	rows, err := tx.Query(ctx, query, payenqueue.Kind, payenqueue.Queue, paymentID)
	if err != nil {
		return nil, nil, err
	}
	list, err := pgx.CollectRows(rows, pgx.RowToStructByName[jobRow])
	if err != nil {
		return nil, nil, err
	}
	if len(list) == 0 {
		return nil, nil, nil
	}
	primary := &list[len(list)-1]
	if recordedJobID != nil {
		if idx := slices.IndexFunc(list, func(j jobRow) bool { return j.ID == *recordedJobID }); idx >= 0 {
			primary = &list[idx]
		}
	}
	return list, primary, nil
}

func loadDecisions(ctx context.Context, tx pgx.Tx, paymentID string) (priorSummary, error) {
	rows, err := tx.Query(ctx, `SELECT decision_id::text AS decision_id, action, actor, reason, dependent_outcome,
		evidence_ref, risk_acknowledged, prior_status, prior_job_state,
		prior_dispatch_count, prior_inquiry_count, prior_job_attempt,
		COALESCE(provider_name, '') AS provider_name, COALESCE(provider_charge_id, '') AS provider_charge_id, COALESCE(decline_code, '') AS decline_code,
		verification_mode, decided_at
		FROM app.payment_recovery
		WHERE payment_id = $1
		ORDER BY decided_at ASC, decision_id ASC`, paymentID)
	if err != nil {
		return priorSummary{}, err
	}
	var s priorSummary
	s.records, err = pgx.AppendRows(s.records, rows, pgx.RowToStructByName[DecisionRecord])
	if err != nil {
		return priorSummary{}, err
	}
	for _, r := range s.records {
		if r.Action == ActionRequeueInquiry || r.Action == ActionRetryPreDispatch {
			s.operatorRequeues++
		}
	}
	return s, nil
}

type recordedDecision struct {
	PaymentID          string
	Action             string
	Actor              string
	Reason             string
	DependentOutcome   string
	EvidenceRef        string
	RiskAcknowledged   bool
	PriorStatus        string
	PriorJobState      string
	PriorDispatchCount int64
	PriorInquiryCount  int64
	PriorJobAttempt    int
	ProviderName       string
	ProviderChargeID   string
	DeclineCode        string
	VerificationMode   string
}

func loadDecisionByID(ctx context.Context, tx pgx.Tx, decisionID string) (recordedDecision, bool, error) {
	rows, err := tx.Query(ctx, `SELECT payment_id::text AS payment_id, action, actor, reason, dependent_outcome,
		evidence_ref, risk_acknowledged, prior_status, prior_job_state,
		prior_dispatch_count, prior_inquiry_count, prior_job_attempt,
		COALESCE(provider_name, '') AS provider_name, COALESCE(provider_charge_id, '') AS provider_charge_id, COALESCE(decline_code, '') AS decline_code,
		verification_mode
		FROM app.payment_recovery
		WHERE decision_id = $1`, decisionID)
	if err != nil {
		return recordedDecision{}, false, err
	}
	r, err := pgx.CollectOneRow(rows, pgx.RowToStructByName[recordedDecision])
	if errors.Is(err, pgx.ErrNoRows) {
		return recordedDecision{}, false, nil
	}
	if err != nil {
		return recordedDecision{}, false, err
	}
	return r, true, nil
}

func sameDecision(r recordedDecision, a Approval) bool {
	if r.PaymentID != a.PaymentID ||
		r.Action != a.Action ||
		r.Actor != a.Actor ||
		r.Reason != a.Reason ||
		r.DependentOutcome != a.DependentOutcome ||
		r.EvidenceRef != a.EvidenceRef ||
		r.RiskAcknowledged != a.RiskAcknowledged ||
		r.PriorStatus != a.ExpectedStatus ||
		r.PriorJobState != a.ExpectedJobState ||
		r.PriorDispatchCount != a.ExpectedDispatchCount ||
		r.PriorInquiryCount != a.ExpectedInquiryCount ||
		r.PriorJobAttempt != a.ExpectedJobAttempt ||
		r.ProviderName != a.ProviderName ||
		r.ProviderChargeID != a.ProviderChargeID ||
		r.DeclineCode != a.DeclineCode {
		return false
	}
	if a.Action == ActionConfirmSucceeded || a.Action == ActionConfirmDeclined {
		wantMode := VerificationOperatorAsserted
		if a.RequireProviderCheck {
			wantMode = VerificationProviderRetrieved
		}
		if r.VerificationMode != wantMode {
			return false
		}
	}
	return true
}

func insertDecision(ctx context.Context, tx pgx.Tx, a Approval, p paymentRow, jobID *int64, jobState string, jobAttempt int, verificationMode string) error {
	_, err := tx.Exec(ctx, `INSERT INTO app.payment_recovery
		(decision_id, payment_id, river_job_id, action, actor, reason, dependent_outcome,
		 evidence_ref, risk_acknowledged, prior_status, prior_job_state,
		 prior_dispatch_count, prior_inquiry_count, prior_job_attempt,
		 provider_name, provider_charge_id, decline_code, verification_mode)
		VALUES (
			@decision_id, @payment_id, @river_job_id, @action, @actor, @reason, @dependent_outcome,
			@evidence_ref, @risk_acknowledged, @prior_status, @prior_job_state,
			@prior_dispatch_count, @prior_inquiry_count, @prior_job_attempt,
			NULLIF(@provider_name::text, ''), NULLIF(@provider_charge_id::text, ''), NULLIF(@decline_code::text, ''), @verification_mode
		)`, pgx.StrictNamedArgs{
		"decision_id":          a.ID,
		"payment_id":           p.paymentID,
		"river_job_id":         jobID,
		"action":               a.Action,
		"actor":                a.Actor,
		"reason":               a.Reason,
		"dependent_outcome":    a.DependentOutcome,
		"evidence_ref":         a.EvidenceRef,
		"risk_acknowledged":    a.RiskAcknowledged,
		"prior_status":         p.Status,
		"prior_job_state":      jobState,
		"prior_dispatch_count": p.DispatchCount,
		"prior_inquiry_count":  p.InquiryCount,
		"prior_job_attempt":    jobAttempt,
		"provider_name":        a.ProviderName,
		"provider_charge_id":   a.ProviderChargeID,
		"decline_code":         a.DeclineCode,
		"verification_mode":    verificationMode,
	})
	return err
}

func mapWriteError(err error) error {
	if pg, ok := errors.AsType[*pgconn.PgError](err); ok && pg.Code == pgerrcode.UniqueViolation {
		return ErrConflict
	}
	return ErrUnavailable
}

func buildReport(p paymentRow, primary *jobRow, jobCount int, prior priorSummary) Report {
	r := Report{
		PaymentID:         p.paymentID,
		TenantID:          p.TenantID,
		ReservationID:     p.ReservationID,
		AmountMinor:       p.AmountMinor,
		Currency:          p.Currency,
		PayBy:             p.PayBy,
		Status:            p.Status,
		DispatchCount:     p.DispatchCount,
		InquiryCount:      p.InquiryCount,
		FirstDispatchedAt: p.FirstDispatchedAt,
		LastDispatchedAt:  p.LastDispatchedAt,
		LastInquiredAt:    p.LastInquiredAt,
		UncertainSince:    p.UncertainSince,
		NotFoundSince:     p.NotFoundSince,
		HadUncertain:      p.hadUncertain(),
		WithinPayWindow:   p.DBNow.Before(p.PayBy),
		JobState:          JobStateMissing,
		JobCount:          jobCount,
		OperatorRequeues:  prior.operatorRequeues,
		Closed:            p.Status == "succeeded" || p.Status == "declined",
		Decisions:         prior.records,
	}
	if p.OrderID != nil {
		r.OrderID = *p.OrderID
	}
	if p.DedupeScope != nil {
		r.DedupeScope = *p.DedupeScope
	}
	if p.ProviderName != nil {
		r.ProviderName = *p.ProviderName
	}
	if p.ProviderChargeID != nil {
		r.ProviderChargeID = *p.ProviderChargeID
	}
	if p.DeclineCode != nil {
		r.DeclineCode = *p.DeclineCode
	}
	if p.EvidenceSource != nil {
		r.EvidenceSource = *p.EvidenceSource
	}
	if p.OutcomeEventID != nil {
		r.OutcomeEventID = *p.OutcomeEventID
	}
	if p.LastErrorCode != nil {
		r.LastErrorCode = *p.LastErrorCode
	}
	if p.RiverJobID != nil {
		r.RiverJobID = *p.RiverJobID
	}
	if primary != nil {
		r.RiverJobID = primary.ID
		r.JobState = string(primary.State)
		r.JobAttempt = primary.Attempt
		r.JobMaxAttempts = primary.MaxAttempts
		r.OpRef = primary.opRef()
	}
	return r
}

func populateDiagnostics(p paymentRow, h Handler, r *Report) {
	if h.Provider == nil {
		return
	}
	caps := h.Provider.Capabilities()
	if p.DedupeScope != nil && *p.DedupeScope != "" && caps.DedupeScope != "" {
		r.ScopeMatches = new(*p.DedupeScope == caps.DedupeScope)
	}
	if effective, ok := p.effectiveUncertain(); ok && p.hadUncertain() {
		r.WithinDedupeWindow = new(caps.IdempotencyWindow > 0 && p.DBNow.Sub(effective) < caps.IdempotencyWindow)
	}
}
