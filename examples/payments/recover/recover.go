package payrecover

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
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
	tenantID          string
	principalID       string
	reservationID     string
	orderID           *string
	amountMinor       int64
	currency          string
	payBy             time.Time
	status            string
	dedupeScope       *string
	activeAttemptID   *string
	dispatchCount     int64
	inquiryCount      int64
	firstDispatchedAt *time.Time
	lastDispatchedAt  *time.Time
	lastInquiredAt    *time.Time
	uncertainSince    *time.Time
	notFoundSince     *time.Time
	providerName      *string
	providerChargeID  *string
	declineCode       *string
	evidenceSource    *string
	outcomeEventID    *string
	lastErrorCode     *string
	riverJobID        *int64
	createdAt         time.Time
	finalizedAt       *time.Time
	dbNow             time.Time
}

func (p paymentRow) hadUncertain() bool {
	return p.status == "dispatching" || p.status == "reconciling" || p.status == "uncertain" || p.status == "needs_reconciliation" || p.uncertainSince != nil
}

func (p paymentRow) effectiveUncertain() (time.Time, bool) {
	if ts := cmp.Or(p.uncertainSince, p.lastDispatchedAt, p.firstDispatchedAt); ts != nil {
		return *ts, true
	}
	return time.Time{}, false
}

type jobRow struct {
	id          int64
	state       rivertype.JobState
	attempt     int
	maxAttempts int
	metadata    []byte
}

func (j jobRow) opRef() string {
	if len(j.metadata) == 0 {
		return ""
	}
	var meta struct {
		OpRef string `json:"op_ref"`
	}
	if json.Unmarshal(j.metadata, &meta) != nil {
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
	jobs, primary, err := loadJobs(ctx, tx, paymentID, p.riverJobID, false)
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

	jobs, primary, err := loadJobs(ctx, tx, a.PaymentID, p.riverJobID, true)
	if err != nil {
		return Report{}, ErrUnavailable
	}
	for _, j := range jobs {
		if j.state == rivertype.JobStateRunning {
			return Report{}, ErrRunning
		}
	}
	prior, err := loadDecisions(ctx, tx, a.PaymentID)
	if err != nil {
		return Report{}, ErrUnavailable
	}

	if rep, done, err := replayTerminalPayment(a, p, jobs, primary, prior, verified, h); err != nil || done {
		return rep, err
	}

	jobID, jobState, jobAttempt := primaryJobSnapshot(primary)
	if p.status != a.ExpectedStatus || p.dispatchCount != a.ExpectedDispatchCount ||
		p.inquiryCount != a.ExpectedInquiryCount || jobState != a.ExpectedJobState || jobAttempt != a.ExpectedJobAttempt {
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
	jobs, primary, err := loadJobs(ctx, tx, a.PaymentID, p.riverJobID, false)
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
	if a.Action == ActionConfirmSucceeded && p.status == "succeeded" {
		if p.providerChargeID != nil && *p.providerChargeID == a.ProviderChargeID &&
			(p.providerName == nil || *p.providerName == a.ProviderName) &&
			(!a.RequireProviderCheck || (p.dedupeScope != nil && *p.dedupeScope == verified.DedupeScope)) {
			rep := buildReport(p, primary, len(jobs), prior)
			populateDiagnostics(p, h, &rep)
			rep.AlreadyApplied = true
			return rep, true, nil
		}
		return Report{}, false, ErrConflict
	}
	if a.Action == ActionConfirmDeclined && p.status == "declined" {
		if p.declineCode != nil && *p.declineCode == a.DeclineCode &&
			sameOptionalString(p.providerName, a.ProviderName) &&
			sameOptionalString(p.providerChargeID, a.ProviderChargeID) &&
			(!a.RequireProviderCheck || (p.dedupeScope != nil && *p.dedupeScope == verified.DedupeScope)) {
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
	return new(primary.id), string(primary.state), primary.attempt
}

func applyPaymentAction(ctx context.Context, tx pgx.Tx, p paymentRow, jobs []jobRow, primary *jobRow, prior priorSummary, a Approval, verified provider.VerifiedCharge, h Handler) (string, error) {
	settleWait := h.DispatchSettleWait
	if settleWait == 0 {
		settleWait = defaultDispatchSettleWait
	}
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
	updatedJobs, updatedPrimary, err := loadJobs(ctx, tx, paymentID, updated.riverJobID, false)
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
	jobs, primary, err := loadJobs(ctx, tx, a.PaymentID, p.riverJobID, false)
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
		if j.id == primaryID {
			continue
		}
		switch j.state {
		case rivertype.JobStateAvailable, rivertype.JobStateRetryable, rivertype.JobStateScheduled,
			rivertype.JobStatePending, rivertype.JobStateRunning, rivertype.JobStateCompleted:
			return true
		case rivertype.JobStateCancelled, rivertype.JobStateDiscarded:
		}
	}
	return false
}

func applyRequeueInquiry(ctx context.Context, tx pgx.Tx, p paymentRow, jobs []jobRow, primary *jobRow, prior priorSummary, a Approval, h Handler, settleWait time.Duration) error {
	if !p.hadUncertain() && p.status != "processing" {
		return ErrIneligible
	}
	if primary == nil || !requeueableJobState(primary.state) {
		return ErrIneligible
	}
	if hasConflictingSiblingJob(jobs, primary.id) {
		return ErrConflict
	}
	if err := checkDispatchSettled(p, settleWait); err != nil {
		return err
	}
	if prior.operatorRequeues >= a.Budget {
		return ErrIneligible
	}
	if p.providerChargeID == nil || *p.providerChargeID == "" {
		if h.Provider == nil {
			return ErrIneligible
		}
		caps := h.Provider.Capabilities()
		if !caps.LookupByReference || p.dedupeScope == nil || *p.dedupeScope == "" || *p.dedupeScope != caps.DedupeScope {
			return ErrIneligible
		}
	} else if h.Provider != nil && p.dedupeScope != nil && *p.dedupeScope != "" {
		if *p.dedupeScope != payworker.EffectiveScope(h.Provider.Capabilities()) {
			return ErrIneligible
		}
	}
	nextStatus := "uncertain"
	if p.providerChargeID != nil && *p.providerChargeID != "" {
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
	if (p.status != "pending" && p.status != "retryable") || p.hadUncertain() {
		return ErrIneligible
	}
	if primary == nil || !requeueableJobState(primary.state) {
		return ErrIneligible
	}
	if hasConflictingSiblingJob(jobs, primary.id) {
		return ErrConflict
	}
	expiredRetry := p.status == "retryable" && p.dispatchCount > 0 && p.providerChargeID == nil
	if prior.operatorRequeues >= a.Budget || (!p.dbNow.Before(p.payBy) && !expiredRetry) {
		return ErrIneligible
	}
	_, err := retryRiverJob(ctx, tx, primary)
	return err
}

func confirmationEvidence(p paymentRow, a Approval, verified provider.VerifiedCharge) (verificationMode, evidenceSource string, err error) {
	if !a.RequireProviderCheck {
		if a.Action == ActionConfirmDeclined && (p.status == "pending" || p.status == "retryable") &&
			p.dispatchCount == 0 && p.uncertainSince == nil && p.providerChargeID == nil &&
			a.ProviderChargeID == "" && a.ProviderName == "" {
			return VerificationOperatorAsserted, payworker.EvidenceOperatorAsserted, nil
		}
		return "", "", ErrIneligible
	}
	if verified.ByReference && (p.providerChargeID == nil || *p.providerChargeID != verified.ProviderChargeID) {
		return "", "", ErrIneligible
	}
	if p.dedupeScope == nil || *p.dedupeScope != verified.DedupeScope ||
		verified.AmountMinor != p.amountMinor || verified.Currency != p.currency {
		return "", "", ErrIneligible
	}
	return VerificationProviderRetrieved, payworker.EvidenceOperatorVerified, nil
}

func applyConfirmSucceeded(ctx context.Context, tx pgx.Tx, p paymentRow, jobs []jobRow, a Approval, verified provider.VerifiedCharge, h Handler, settleWait time.Duration) (string, error) {
	if p.status == "succeeded" || p.status == "declined" || p.status == "pending" || p.status == "retryable" {
		return VerificationNone, ErrIneligible
	}
	if err := checkDispatchSettled(p, settleWait); err != nil {
		return VerificationNone, err
	}
	if p.providerChargeID != nil && *p.providerChargeID != "" && *p.providerChargeID != a.ProviderChargeID {
		return VerificationNone, ErrConflict
	}
	if p.providerName != nil && *p.providerName != "" && *p.providerName != a.ProviderName {
		return VerificationNone, ErrConflict
	}
	mode, evidenceSource, err := confirmationEvidence(p, a, verified)
	if err != nil {
		return VerificationNone, err
	}
	eventID, err := uuid.NewV7()
	if err != nil {
		return VerificationNone, ErrUnavailable
	}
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
		if p.orderID != nil {
			orderID = *p.orderID
		}
		if err := h.OnSettledTx(ctx, tx, payworker.Outcome{
			EventID:          eventID.String(),
			TenantID:         p.tenantID,
			PaymentID:        p.paymentID,
			ReservationID:    p.reservationID,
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
	if p.status == "succeeded" || p.status == "declined" {
		return VerificationNone, ErrIneligible
	}
	if (p.status == "pending" || p.status == "retryable") && a.RequireProviderCheck {
		return VerificationNone, ErrIneligible
	}
	if err := checkDispatchSettled(p, settleWait); err != nil {
		return VerificationNone, err
	}
	if p.providerChargeID != nil && *p.providerChargeID != "" && a.ProviderChargeID != "" && *p.providerChargeID != a.ProviderChargeID {
		return VerificationNone, ErrConflict
	}
	if p.providerName != nil && *p.providerName != "" && a.ProviderName != "" && *p.providerName != a.ProviderName {
		return VerificationNone, ErrConflict
	}
	mode, evidenceSource, err := confirmationEvidence(p, a, verified)
	if err != nil {
		return VerificationNone, err
	}
	eventID, err := uuid.NewV7()
	if err != nil {
		return VerificationNone, ErrUnavailable
	}
	var provNameArg, provChargeArg *string
	if a.ProviderName != "" {
		v := a.ProviderName
		provNameArg = &v
	}
	if a.ProviderChargeID != "" {
		v := a.ProviderChargeID
		provChargeArg = &v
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
		if p.orderID != nil {
			orderID = *p.orderID
		}
		if err := h.OnSettledTx(ctx, tx, payworker.Outcome{
			EventID:          eventID.String(),
			TenantID:         p.tenantID,
			PaymentID:        p.paymentID,
			ReservationID:    p.reservationID,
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
	if p.status != "dispatching" && p.status != "reconciling" && p.status != "uncertain" && p.status != "needs_reconciliation" {
		return nil
	}
	if p.status == "dispatching" && p.lastDispatchedAt == nil {
		return ErrRunning
	}
	if p.lastDispatchedAt != nil && p.dbNow.Sub(*p.lastDispatchedAt) < settleWait {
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
		ID:      primary.id,
		Kind:    payenqueue.Kind,
		Queue:   payenqueue.Queue,
		Attempt: primary.attempt,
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
		switch j.state {
		case rivertype.JobStateAvailable, rivertype.JobStateRetryable, rivertype.JobStateScheduled, rivertype.JobStatePending:
			open = append(open, j.id)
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
		last_error_code, river_job_id, created_at, finalized_at, clock_timestamp()
		FROM app.payments
		WHERE payment_id = $1`
	if forUpdate {
		query += ` FOR UPDATE`
	}
	var p paymentRow
	p.paymentID = paymentID
	err := tx.QueryRow(ctx, query, paymentID).Scan(
		&p.tenantID, &p.principalID, &p.reservationID, &p.orderID, &p.amountMinor, &p.currency,
		&p.payBy, &p.status, &p.dedupeScope, &p.activeAttemptID, &p.dispatchCount, &p.inquiryCount,
		&p.firstDispatchedAt, &p.lastDispatchedAt, &p.lastInquiredAt, &p.uncertainSince, &p.notFoundSince,
		&p.providerName, &p.providerChargeID, &p.declineCode, &p.evidenceSource, &p.outcomeEventID,
		&p.lastErrorCode, &p.riverJobID, &p.createdAt, &p.finalizedAt, &p.dbNow,
	)
	return p, err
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
	list, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (jobRow, error) {
		var j jobRow
		err := row.Scan(&j.id, &j.state, &j.attempt, &j.maxAttempts, &j.metadata)
		return j, err
	})
	if err != nil {
		return nil, nil, err
	}
	if len(list) == 0 {
		return nil, nil, nil
	}
	primary := &list[len(list)-1]
	if recordedJobID != nil {
		for i := range list {
			if list[i].id == *recordedJobID {
				primary = &list[i]
				break
			}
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
	var provName, provChargeID, declineCode *string
	if a.ProviderName != "" {
		provName = new(a.ProviderName)
	}
	if a.ProviderChargeID != "" {
		provChargeID = new(a.ProviderChargeID)
	}
	if a.DeclineCode != "" {
		declineCode = new(a.DeclineCode)
	}
	_, err := tx.Exec(ctx, `INSERT INTO app.payment_recovery
		(decision_id, payment_id, river_job_id, action, actor, reason, dependent_outcome,
		 evidence_ref, risk_acknowledged, prior_status, prior_job_state,
		 prior_dispatch_count, prior_inquiry_count, prior_job_attempt,
		 provider_name, provider_charge_id, decline_code, verification_mode)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18)`,
		a.ID, p.paymentID, jobID, a.Action, a.Actor, a.Reason, a.DependentOutcome,
		a.EvidenceRef, a.RiskAcknowledged, p.status, jobState,
		p.dispatchCount, p.inquiryCount, jobAttempt,
		provName, provChargeID, declineCode, verificationMode)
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
		TenantID:          p.tenantID,
		ReservationID:     p.reservationID,
		AmountMinor:       p.amountMinor,
		Currency:          p.currency,
		PayBy:             p.payBy,
		Status:            p.status,
		DispatchCount:     p.dispatchCount,
		InquiryCount:      p.inquiryCount,
		FirstDispatchedAt: p.firstDispatchedAt,
		LastDispatchedAt:  p.lastDispatchedAt,
		LastInquiredAt:    p.lastInquiredAt,
		UncertainSince:    p.uncertainSince,
		NotFoundSince:     p.notFoundSince,
		HadUncertain:      p.hadUncertain(),
		WithinPayWindow:   p.dbNow.Before(p.payBy),
		JobState:          JobStateMissing,
		JobCount:          jobCount,
		OperatorRequeues:  prior.operatorRequeues,
		Closed:            p.status == "succeeded" || p.status == "declined",
		Decisions:         prior.records,
	}
	if p.orderID != nil {
		r.OrderID = *p.orderID
	}
	if p.dedupeScope != nil {
		r.DedupeScope = *p.dedupeScope
	}
	if p.providerName != nil {
		r.ProviderName = *p.providerName
	}
	if p.providerChargeID != nil {
		r.ProviderChargeID = *p.providerChargeID
	}
	if p.declineCode != nil {
		r.DeclineCode = *p.declineCode
	}
	if p.evidenceSource != nil {
		r.EvidenceSource = *p.evidenceSource
	}
	if p.outcomeEventID != nil {
		r.OutcomeEventID = *p.outcomeEventID
	}
	if p.lastErrorCode != nil {
		r.LastErrorCode = *p.lastErrorCode
	}
	if p.riverJobID != nil {
		r.RiverJobID = *p.riverJobID
	}
	if primary != nil {
		r.RiverJobID = primary.id
		r.JobState = string(primary.state)
		r.JobAttempt = primary.attempt
		r.JobMaxAttempts = primary.maxAttempts
		r.OpRef = primary.opRef()
	}
	return r
}

func populateDiagnostics(p paymentRow, h Handler, r *Report) {
	if h.Provider == nil {
		return
	}
	caps := h.Provider.Capabilities()
	if p.dedupeScope != nil && *p.dedupeScope != "" && caps.DedupeScope != "" {
		r.ScopeMatches = new(*p.dedupeScope == caps.DedupeScope)
	}
	if effective, ok := p.effectiveUncertain(); ok && p.hadUncertain() {
		r.WithinDedupeWindow = new(caps.IdempotencyWindow > 0 && p.dbNow.Sub(effective) < caps.IdempotencyWindow)
	}
}
