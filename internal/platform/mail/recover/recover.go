package mailrecover

import (
	"cmp"
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	jobenqueue "example.com/backend/internal/platform/jobs/enqueue"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/strict"
)

const defaultDispatchSettleWait = 15 * time.Second

type VerifiedMessage struct {
	ProviderName      string
	ProviderMessageID string
	DedupeScope       string
	DeliveryIDTag     string
	AcceptedAt        time.Time
}

type Handler struct {
	Prepare            func(ctx context.Context, tx pgx.Tx, d mailworker.Delivery) (mailworker.Prepared, error)
	PrepareRemote      func(ctx context.Context, d mailworker.Delivery) (mailworker.Prepared, error)
	Transport          mailworker.Transport
	Verify             func(ctx context.Context, deliveryID, providerMessageID string) (VerifiedMessage, error)
	CheckAccess        func(ctx context.Context, pool *pgxpool.Pool) error
	DispatchSettleWait time.Duration
}

type DecisionRecord struct {
	DecisionID            string    `json:"decision_id"`
	Action                string    `json:"action"`
	Actor                 string    `json:"actor"`
	Reason                string    `json:"reason"`
	DependentOutcome      string    `json:"dependent_outcome,omitzero"`
	EvidenceRef           string    `json:"evidence_ref,omitzero"`
	RiskAcknowledged      bool      `json:"risk_acknowledged,omitzero"`
	PriorStatus           string    `json:"prior_status"`
	PriorJobState         string    `json:"prior_job_state"`
	PriorAttemptCount     int64     `json:"prior_attempt_count"`
	PriorJobAttempt       int       `json:"prior_job_attempt"`
	ProviderName          string    `json:"provider_name,omitzero"`
	ProviderMessageID     string    `json:"provider_message_id,omitzero"`
	VerificationMode      string    `json:"verification_mode,omitzero"`
	ReplacementDeliveryID string    `json:"replacement_delivery_id,omitzero"`
	DecidedAt             time.Time `json:"decided_at"`
}

type Report struct {
	DeliveryID            string           `json:"delivery_id"`
	DeliveryKey           string           `json:"delivery_key"`
	SourceKind            string           `json:"source_kind"`
	SourceID              string           `json:"source_id"`
	TemplateName          string           `json:"template_name"`
	TemplateVersion       int64            `json:"template_version"`
	SendBy                time.Time        `json:"send_by"`
	Status                string           `json:"status"`
	DedupeScope           string           `json:"dedupe_scope,omitzero"`
	AttemptCount          int64            `json:"attempt_count"`
	FirstAttemptedAt      *time.Time       `json:"first_attempted_at,omitzero"`
	LastAttemptedAt       *time.Time       `json:"last_attempted_at,omitzero"`
	UncertainSince        *time.Time       `json:"uncertain_since,omitzero"`
	HadUncertain          bool             `json:"had_uncertain"`
	WithinSendWindow      bool             `json:"within_send_window"`
	WithinDedupeWindow    *bool            `json:"within_dedupe_window,omitzero"`
	ScopeMatches          *bool            `json:"scope_matches,omitzero"`
	HashMatches           *bool            `json:"hash_matches,omitzero"`
	Eligible              *bool            `json:"eligible,omitzero"`
	EligibilityReason     string           `json:"eligibility_reason,omitzero"`
	ProviderName          string           `json:"provider_name,omitzero"`
	ProviderMessageID     string           `json:"provider_message_id,omitzero"`
	ProviderReplayed      *bool            `json:"provider_replayed,omitzero"`
	CancelReason          string           `json:"cancel_reason,omitzero"`
	LastErrorCode         string           `json:"last_error_code,omitzero"`
	RiverJobID            int64            `json:"river_job_id,omitzero"`
	JobState              string           `json:"job_state"`
	JobAttempt            int              `json:"job_attempt"`
	JobMaxAttempts        int              `json:"job_max_attempts"`
	JobCount              int              `json:"job_count"`
	OpRef                 string           `json:"op_ref,omitzero"`
	OperatorRetries       int64            `json:"operator_retries"`
	Closed                bool             `json:"closed"`
	ReplacementDeliveryID string           `json:"replacement_delivery_id,omitzero"`
	DuplicateRisk         bool             `json:"duplicate_risk,omitzero"`
	AlreadyApplied        bool             `json:"already_applied,omitzero"`
	Decisions             []DecisionRecord `json:"decisions,omitzero"`
}

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if pool == nil {
		return jobenqueue.ErrAccess
	}
	var ok bool
	err := pool.QueryRow(ctx, `SELECT `+mailenqueue.AccessSQL+`
		AND has_table_privilege('app.mail_deliveries', 'SELECT')
		AND (SELECT bool_and(has_column_privilege('app.mail_deliveries', col, 'UPDATE'))
			FROM unnest(ARRAY['status','active_attempt_id','uncertain_since',
				'provider_name','provider_message_id','provider_replayed',
				'cancel_reason','last_error_code','accepted_at','finalized_at']) AS col)
		AND has_table_privilege('app.mail_delivery_recovery', 'SELECT')
		AND has_table_privilege('app.mail_delivery_recovery', 'INSERT')
		AND (SELECT bool_and(has_column_privilege('app.river_job', col, 'UPDATE'))
			FROM unnest(ARRAY['finalized_at','max_attempts','metadata','scheduled_at','state']) AS col)`).Scan(&ok)
	if err != nil || !ok {
		return jobenqueue.ErrAccess
	}
	return nil
}

func Inspect(ctx context.Context, pool *pgxpool.Pool, deliveryID string, h Handler) (Report, error) {
	if pool == nil || h.DispatchSettleWait < 0 {
		return Report{}, ErrUnavailable
	}
	if !strict.ValidUUID(deliveryID) {
		return Report{}, ErrDenied
	}
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		return Report{}, ErrUnavailable
	}
	defer func() { _ = postgres.Rollback(ctx, tx) }()

	state, err := loadDeliveryState(ctx, tx, deliveryID, false)
	if errors.Is(err, pgx.ErrNoRows) {
		return Report{}, ErrIneligible
	}
	if err != nil {
		return Report{}, ErrUnavailable
	}
	report := state.report()
	populateDiagnostics(ctx, tx, state.delivery, h, &report)
	if ctx.Err() != nil {
		return Report{}, ErrUnavailable
	}
	return report, nil
}

func Run(ctx context.Context, pool *pgxpool.Pool, a Approval, h Handler) (Report, error) {
	if err := a.Validate(); err != nil {
		return Report{}, err
	}
	if pool == nil || h.DispatchSettleWait < 0 {
		return Report{}, ErrUnavailable
	}
	if a.Action == ActionInspect {
		return Inspect(ctx, pool, a.DeliveryID, h)
	}
	if err := validateHandler(a, h); err != nil {
		return Report{}, err
	}

	remote := h.PrepareRemote != nil && (a.Action == ActionRetry || a.Action == ActionRetryIdempotent || a.Action == ActionReissue)
	replay, candidate, err := readDecision(ctx, pool, a, remote)
	if err != nil || replay.AlreadyApplied {
		return replay, err
	}
	if remote {
		h.Prepare = prepareRemote(ctx, a, h, candidate)
	}

	verified, err := verifyAcceptedProvider(ctx, a, h)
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

	d, err := loadLockedDelivery(ctx, tx, a)
	if err != nil {
		return Report{}, err
	}
	if rep, done, err := replayDecisionInTx(ctx, tx, a, d); err != nil || done {
		return rep, err
	}

	state, err := loadDeliveryDetails(ctx, tx, d, true)
	if err != nil {
		return Report{}, ErrUnavailable
	}
	if state.hasRunningJob() {
		return Report{}, ErrRunning
	}

	rtx := recoveryTx{
		tx:         tx,
		state:      state,
		approval:   a,
		handler:    h,
		verified:   verified,
		settleWait: cmp.Or(h.DispatchSettleWait, defaultDispatchSettleWait),
	}
	if rep, done, err := rtx.replayAcceptedDelivery(); err != nil || done {
		return rep, err
	}

	snap := state.primaryJobSnapshot()
	if d.status != deliveryStatus(a.ExpectedStatus) || d.attemptCount != a.ExpectedAttempt ||
		snap.state != a.ExpectedJobState || snap.attempt != a.ExpectedJobAttempt {
		return Report{}, ErrIneligible
	}

	outcome, err := rtx.applyAction(ctx)
	if err != nil {
		return Report{}, err
	}
	if err := rtx.insertDecision(ctx, snap, outcome); err != nil {
		return Report{}, mapWriteError(err)
	}
	return commitAndBuildReport(ctx, tx, a.DeliveryID, outcome.replacementID)
}

func validateHandler(a Approval, h Handler) error {
	validSource := (h.Prepare == nil) != (h.PrepareRemote == nil)
	switch a.Action {
	case ActionRetry, ActionReissue:
		if !validSource {
			return ErrUnavailable
		}
	case ActionRetryIdempotent:
		if !validSource || h.Transport == nil || h.Transport.IdempotencyWindow() <= 0 || strings.TrimSpace(h.Transport.DedupeScope()) == "" {
			return ErrUnavailable
		}
	case ActionConfirmAccepted:
		if a.RequireProviderCheck && h.Verify == nil {
			return ErrUnavailable
		}
	}
	return nil
}

func readDecision(ctx context.Context, pool *pgxpool.Pool, a Approval, needDelivery bool) (Report, mailworker.Delivery, error) {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		return Report{}, mailworker.Delivery{}, ErrUnavailable
	}
	defer func() { _ = postgres.Rollback(ctx, tx) }()

	if _, err := tx.Exec(ctx, `SELECT set_config('statement_timeout', '1s', true)`); err != nil {
		return Report{}, mailworker.Delivery{}, ErrUnavailable
	}

	existing, found, err := loadDecisionByID(ctx, tx, a.ID)
	if err != nil {
		return Report{}, mailworker.Delivery{}, ErrUnavailable
	}
	if !found && !needDelivery {
		return Report{}, mailworker.Delivery{}, nil
	}
	if found && !sameDecision(existing, a) {
		return Report{}, mailworker.Delivery{}, ErrConflict
	}
	d, err := loadDelivery(ctx, tx, a.DeliveryID, false)
	if !found && errors.Is(err, pgx.ErrNoRows) {
		return Report{}, mailworker.Delivery{}, ErrIneligible
	}
	if err != nil {
		return Report{}, mailworker.Delivery{}, ErrUnavailable
	}
	if !found {
		if d.status != deliveryStatus(a.ExpectedStatus) || d.attemptCount != a.ExpectedAttempt {
			return Report{}, mailworker.Delivery{}, ErrIneligible
		}
		return Report{}, d.delivery, nil
	}
	state, err := loadDeliveryDetails(ctx, tx, d, false)
	if err != nil {
		return Report{}, mailworker.Delivery{}, ErrUnavailable
	}
	report := state.report()
	report.AlreadyApplied = true
	return report, mailworker.Delivery{}, nil
}

func prepareRemote(ctx context.Context, a Approval, h Handler, candidate mailworker.Delivery) func(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error) {
	if a.Action == ActionReissue {
		candidate.SendBy = a.ReissueSendBy.UTC()
		if a.ReissueTemplateVer > 0 {
			candidate.TemplateVersion = a.ReissueTemplateVer
		}
	}
	value, prepareErr := h.PrepareRemote(ctx, candidate)
	return func(_ context.Context, _ pgx.Tx, locked mailworker.Delivery) (mailworker.Prepared, error) {
		if !sameDelivery(locked, candidate) {
			return mailworker.Prepared{}, ErrConflict
		}
		return value, prepareErr
	}
}

func sameDelivery(a, b mailworker.Delivery) bool {
	return a.ID == b.ID &&
		a.DeliveryKey == b.DeliveryKey &&
		a.SourceKind == b.SourceKind &&
		a.SourceID == b.SourceID &&
		a.TemplateName == b.TemplateName &&
		a.TemplateVersion == b.TemplateVersion &&
		a.SendBy.Equal(b.SendBy)
}

func verifyAcceptedProvider(ctx context.Context, a Approval, h Handler) (VerifiedMessage, error) {
	if a.Action != ActionConfirmAccepted || !a.RequireProviderCheck {
		return VerifiedMessage{}, nil
	}
	verified, err := h.Verify(ctx, a.DeliveryID, a.ProviderMessageID)
	if err != nil {
		if errors.Is(err, mailworker.ErrRejected) || errors.Is(err, mailworker.ErrConflict) || errors.Is(err, ErrIneligible) {
			return VerifiedMessage{}, ErrIneligible
		}
		return VerifiedMessage{}, ErrUnavailable
	}
	if verified.ProviderMessageID != a.ProviderMessageID ||
		verified.ProviderName != a.ProviderName ||
		verified.DeliveryIDTag != a.DeliveryID ||
		strings.TrimSpace(verified.DedupeScope) == "" {
		return VerifiedMessage{}, ErrIneligible
	}
	return verified, nil
}

func loadLockedDelivery(ctx context.Context, tx pgx.Tx, a Approval) (deliveryRow, error) {
	d, err := loadDelivery(ctx, tx, a.DeliveryID, true)
	if errors.Is(err, pgx.ErrNoRows) {
		_, found, lookupErr := loadDecisionByID(ctx, tx, a.ID)
		if lookupErr != nil {
			return deliveryRow{}, ErrUnavailable
		}
		if found {
			return deliveryRow{}, ErrConflict
		}
		return deliveryRow{}, ErrIneligible
	}
	if err != nil {
		return deliveryRow{}, ErrUnavailable
	}
	return d, nil
}

func replayDecisionInTx(ctx context.Context, tx pgx.Tx, a Approval, d deliveryRow) (Report, bool, error) {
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
	state, err := loadDeliveryDetails(ctx, tx, d, false)
	if err != nil {
		return Report{}, false, ErrUnavailable
	}
	report := state.report()
	report.AlreadyApplied = true
	return report, true, nil
}

func commitAndBuildReport(ctx context.Context, tx pgx.Tx, deliveryID, replacementID string) (Report, error) {
	state, err := loadDeliveryState(ctx, tx, deliveryID, false)
	if err != nil {
		return Report{}, ErrUnavailable
	}
	if err := postgres.Commit(ctx, tx); err != nil {
		if errors.Is(err, postgres.ErrCommitUnknown) {
			return Report{}, ErrOutcomeUnknown
		}
		return Report{}, mapWriteError(err)
	}
	report := state.report()
	if replacementID != "" {
		report.ReplacementDeliveryID = replacementID
	}
	return report, nil
}
