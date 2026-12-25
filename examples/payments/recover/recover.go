package payrecover

import (
	"cmp"
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/provider"
	payworker "example.com/backend/examples/payments/worker"
	jobenqueue "example.com/backend/internal/platform/jobs/enqueue"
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

func Inspect(ctx context.Context, pool *pgxpool.Pool, paymentID string, h Handler) (Report, error) {
	if pool == nil || h.DispatchSettleWait < 0 {
		return Report{}, ErrUnavailable
	}
	if !strict.ValidUUID(paymentID) {
		return Report{}, ErrDenied
	}
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return Report{}, ErrUnavailable
	}
	defer func() { _ = postgres.Rollback(ctx, tx) }()

	if _, err := tx.Exec(ctx, `SET LOCAL statement_timeout = '1s'`); err != nil {
		return Report{}, ErrUnavailable
	}
	snap, err := loadSnapshot(ctx, tx, paymentID)
	if errors.Is(err, pgx.ErrNoRows) {
		return Report{}, ErrIneligible
	}
	if err != nil {
		return Report{}, ErrUnavailable
	}
	return snap.report(h), nil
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

	snap, err := lockSnapshotDetails(ctx, tx, p)
	if err != nil {
		return Report{}, ErrUnavailable
	}
	if snap.hasRunningJob() {
		return Report{}, ErrRunning
	}

	rtx := recoveryTx{
		tx:         tx,
		snap:       snap,
		approval:   a,
		handler:    h,
		verified:   verified,
		settleWait: cmp.Or(h.DispatchSettleWait, defaultDispatchSettleWait),
	}
	if rep, done, err := rtx.replayTerminalPayment(); err != nil || done {
		return rep, err
	}

	jobSnap := snap.primaryJobSnapshot()
	if p.Status != paymentStatus(a.ExpectedStatus) || p.DispatchCount != a.ExpectedDispatchCount ||
		p.InquiryCount != a.ExpectedInquiryCount || jobSnap.state != a.ExpectedJobState || jobSnap.attempt != a.ExpectedJobAttempt {
		return Report{}, ErrIneligible
	}

	verificationMode, err := rtx.applyAction(ctx)
	if err != nil {
		return Report{}, err
	}
	if err := rtx.insertDecision(ctx, jobSnap, verificationMode); err != nil {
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
	p, err := lockPayment(ctx, tx, a.PaymentID)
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
	snap, err := loadSnapshotDetails(ctx, tx, p)
	if err != nil {
		return Report{}, false, ErrUnavailable
	}
	rep := snap.report(h)
	rep.AlreadyApplied = true
	return rep, true, nil
}

func commitAndBuildReport(ctx context.Context, tx pgx.Tx, paymentID string, h Handler) (Report, error) {
	snap, err := loadSnapshot(ctx, tx, paymentID)
	if err != nil {
		return Report{}, ErrUnavailable
	}
	if err := postgres.Commit(ctx, tx); err != nil {
		if errors.Is(err, postgres.ErrCommitUnknown) {
			return Report{}, ErrOutcomeUnknown
		}
		return Report{}, mapWriteError(err)
	}
	return snap.report(h), nil
}

func readDecision(ctx context.Context, pool *pgxpool.Pool, a Approval, h Handler) (Report, error) {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return Report{}, ErrUnavailable
	}
	defer func() { _ = postgres.Rollback(ctx, tx) }()

	if _, err := tx.Exec(ctx, `SET LOCAL statement_timeout = '1s'`); err != nil {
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
	snap, err := loadSnapshot(ctx, tx, a.PaymentID)
	if err != nil {
		return Report{}, ErrUnavailable
	}
	rep := snap.report(h)
	rep.AlreadyApplied = true
	return rep, nil
}
