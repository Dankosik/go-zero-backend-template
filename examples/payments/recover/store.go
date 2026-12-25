package payrecover

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/riverqueue/river/rivertype"

	payenqueue "example.com/backend/examples/payments/enqueue"
)

type paymentRow struct {
	paymentID         string
	TenantID          string        `db:"tenant_id"`
	ReservationID     string        `db:"reservation_id"`
	OrderID           string        `db:"order_id"`
	AmountMinor       int64         `db:"amount_minor"`
	Currency          string        `db:"currency"`
	PayBy             time.Time     `db:"pay_by"`
	Status            paymentStatus `db:"status"`
	DedupeScope       string        `db:"dedupe_scope"`
	DispatchCount     int64         `db:"dispatch_count"`
	InquiryCount      int64         `db:"inquiry_count"`
	FirstDispatchedAt *time.Time    `db:"first_dispatched_at"`
	LastDispatchedAt  *time.Time    `db:"last_dispatched_at"`
	LastInquiredAt    *time.Time    `db:"last_inquired_at"`
	UncertainSince    *time.Time    `db:"uncertain_since"`
	NotFoundSince     *time.Time    `db:"not_found_since"`
	ProviderName      string        `db:"provider_name"`
	ProviderChargeID  string        `db:"provider_charge_id"`
	DeclineCode       string        `db:"decline_code"`
	EvidenceSource    string        `db:"evidence_source"`
	OutcomeEventID    string        `db:"outcome_event_id"`
	LastErrorCode     string        `db:"last_error_code"`
	RiverJobID        *int64        `db:"river_job_id"`
	DBNow             time.Time     `db:"db_now"`
}

func (p paymentRow) hadUncertain() bool {
	return p.Status.isUncertain() || p.UncertainSince != nil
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

type jobSnapshot struct {
	id      *int64
	state   string
	attempt int
}

type priorSummary struct {
	records          []DecisionRecord
	operatorRequeues int64
}

type paymentSnapshot struct {
	payment paymentRow
	jobs    []jobRow
	primary *jobRow
	prior   priorSummary
}

func (s paymentSnapshot) primaryJobSnapshot() jobSnapshot {
	if s.primary == nil {
		return jobSnapshot{state: JobStateMissing}
	}
	return jobSnapshot{
		id:      new(s.primary.ID),
		state:   string(s.primary.State),
		attempt: s.primary.Attempt,
	}
}

func (s paymentSnapshot) hasRunningJob() bool {
	return slices.ContainsFunc(s.jobs, func(j jobRow) bool { return j.State == rivertype.JobStateRunning })
}

const selectPaymentSQL = `SELECT tenant_id::text, reservation_id::text,
		COALESCE(order_id::text, '') AS order_id, amount_minor, currency,
		pay_by, status, COALESCE(dedupe_scope, '') AS dedupe_scope,
		dispatch_count, inquiry_count,
		first_dispatched_at, last_dispatched_at, last_inquired_at, uncertain_since, not_found_since,
		COALESCE(provider_name, '') AS provider_name, COALESCE(provider_charge_id, '') AS provider_charge_id,
		COALESCE(decline_code, '') AS decline_code, COALESCE(evidence_source, '') AS evidence_source,
		COALESCE(outcome_event_id::text, '') AS outcome_event_id,
		COALESCE(last_error_code, '') AS last_error_code, river_job_id, clock_timestamp() AS db_now
	FROM app.payments
	WHERE payment_id = $1`

const selectJobsSQL = `SELECT id, state::text, attempt, max_attempts, metadata
	FROM app.river_job
	WHERE kind = $1 AND queue = $2 AND args @> jsonb_build_object('payment_id', $3::text)
	ORDER BY id ASC`

func loadPayment(ctx context.Context, tx pgx.Tx, paymentID string) (paymentRow, error) {
	return queryPayment(ctx, tx, selectPaymentSQL, paymentID)
}

func lockPayment(ctx context.Context, tx pgx.Tx, paymentID string) (paymentRow, error) {
	return queryPayment(ctx, tx, selectPaymentSQL+` FOR UPDATE`, paymentID)
}

func queryPayment(ctx context.Context, tx pgx.Tx, query, paymentID string) (paymentRow, error) {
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

func loadJobs(ctx context.Context, tx pgx.Tx, paymentID string, recordedJobID *int64) ([]jobRow, *jobRow, error) {
	return queryJobs(ctx, tx, selectJobsSQL, paymentID, recordedJobID)
}

func lockJobs(ctx context.Context, tx pgx.Tx, paymentID string, recordedJobID *int64) ([]jobRow, *jobRow, error) {
	return queryJobs(ctx, tx, selectJobsSQL+` FOR UPDATE`, paymentID, recordedJobID)
}

func queryJobs(ctx context.Context, tx pgx.Tx, query, paymentID string, recordedJobID *int64) ([]jobRow, *jobRow, error) {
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

func loadSnapshot(ctx context.Context, tx pgx.Tx, paymentID string) (paymentSnapshot, error) {
	p, err := loadPayment(ctx, tx, paymentID)
	if err != nil {
		return paymentSnapshot{}, err
	}
	return loadSnapshotDetails(ctx, tx, p)
}

func loadSnapshotDetails(ctx context.Context, tx pgx.Tx, p paymentRow) (paymentSnapshot, error) {
	jobs, primary, err := loadJobs(ctx, tx, p.paymentID, p.RiverJobID)
	if err != nil {
		return paymentSnapshot{}, err
	}
	prior, err := loadDecisions(ctx, tx, p.paymentID)
	if err != nil {
		return paymentSnapshot{}, err
	}
	return paymentSnapshot{
		payment: p,
		jobs:    jobs,
		primary: primary,
		prior:   prior,
	}, nil
}

func lockSnapshotDetails(ctx context.Context, tx pgx.Tx, p paymentRow) (paymentSnapshot, error) {
	jobs, primary, err := lockJobs(ctx, tx, p.paymentID, p.RiverJobID)
	if err != nil {
		return paymentSnapshot{}, err
	}
	prior, err := loadDecisions(ctx, tx, p.paymentID)
	if err != nil {
		return paymentSnapshot{}, err
	}
	return paymentSnapshot{
		payment: p,
		jobs:    jobs,
		primary: primary,
		prior:   prior,
	}, nil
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

func expectedDecision(a Approval) recordedDecision {
	mode := VerificationNone
	if a.Action == ActionConfirmSucceeded || a.Action == ActionConfirmDeclined {
		mode = VerificationOperatorAsserted
		if a.RequireProviderCheck {
			mode = VerificationProviderRetrieved
		}
	}
	return recordedDecision{
		PaymentID:          a.PaymentID,
		Action:             a.Action,
		Actor:              a.Actor,
		Reason:             a.Reason,
		DependentOutcome:   a.DependentOutcome,
		EvidenceRef:        a.EvidenceRef,
		RiskAcknowledged:   a.RiskAcknowledged,
		PriorStatus:        a.ExpectedStatus,
		PriorJobState:      a.ExpectedJobState,
		PriorDispatchCount: a.ExpectedDispatchCount,
		PriorInquiryCount:  a.ExpectedInquiryCount,
		PriorJobAttempt:    a.ExpectedJobAttempt,
		ProviderName:       a.ProviderName,
		ProviderChargeID:   a.ProviderChargeID,
		DeclineCode:        a.DeclineCode,
		VerificationMode:   mode,
	}
}

func sameDecision(r recordedDecision, a Approval) bool {
	return r == expectedDecision(a)
}

func (r *recoveryTx) insertDecision(ctx context.Context, snap jobSnapshot, verificationMode string) error {
	a := r.approval
	p := r.snap.payment
	_, err := r.tx.Exec(ctx, `INSERT INTO app.payment_recovery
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
		"river_job_id":         snap.id,
		"action":               a.Action,
		"actor":                a.Actor,
		"reason":               a.Reason,
		"dependent_outcome":    a.DependentOutcome,
		"evidence_ref":         a.EvidenceRef,
		"risk_acknowledged":    a.RiskAcknowledged,
		"prior_status":         string(p.Status),
		"prior_job_state":      snap.state,
		"prior_dispatch_count": p.DispatchCount,
		"prior_inquiry_count":  p.InquiryCount,
		"prior_job_attempt":    snap.attempt,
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
