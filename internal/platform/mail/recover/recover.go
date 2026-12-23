package mailrecover

import (
	"bytes"
	"context"
	"crypto/sha256"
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

	jobenqueue "example.com/backend/internal/platform/jobs/enqueue"
	jobrepair "example.com/backend/internal/platform/jobs/repair"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	mailtemplate "example.com/backend/internal/platform/mail/template"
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

type deliveryRow struct {
	delivery         mailworker.Delivery
	status           string
	dedupeScope      *string
	requestSHA256    []byte
	activeAttemptID  *string
	attemptCount     int64
	firstAttemptedAt *time.Time
	lastAttemptedAt  *time.Time
	uncertainSince   *time.Time
	providerName     *string
	providerMsgID    *string
	providerReplayed *bool
	cancelReason     *string
	lastErrorCode    *string
	riverJobID       *int64
	createdAt        time.Time
	acceptedAt       *time.Time
	finalizedAt      *time.Time
	dbNow            time.Time
}

func (d deliveryRow) hadUncertain() bool {
	return d.status == "uncertain" || d.status == "dispatching" || d.status == "needs_reconciliation" || d.uncertainSince != nil
}

func (d deliveryRow) effectiveUncertain() (time.Time, bool) {
	switch {
	case d.uncertainSince != nil:
		return *d.uncertainSince, true
	case d.lastAttemptedAt != nil:
		return *d.lastAttemptedAt, true
	case d.firstAttemptedAt != nil:
		return *d.firstAttemptedAt, true
	default:
		return time.Time{}, false
	}
}

type jobRow struct {
	id          int64
	state       rivertype.JobState
	attempt     int
	maxAttempts int
	scheduledAt time.Time
	finalizedAt *time.Time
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
	operatorRetries  int64
	hasDispose       bool
	hasReissue       bool
	hasConfirm       bool
	replacementDelID string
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

	d, err := loadDelivery(ctx, tx, deliveryID, false)
	if errors.Is(err, pgx.ErrNoRows) {
		return Report{}, ErrIneligible
	}
	if err != nil {
		return Report{}, ErrUnavailable
	}
	jobs, primary, err := loadJobs(ctx, tx, deliveryID, d.riverJobID, false)
	if err != nil {
		return Report{}, ErrUnavailable
	}
	prior, err := loadDecisions(ctx, tx, deliveryID)
	if err != nil {
		return Report{}, ErrUnavailable
	}
	report := buildReport(d, primary, len(jobs), prior)
	populateDiagnostics(ctx, tx, d, h, &report)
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

	jobs, primary, err := loadJobs(ctx, tx, a.DeliveryID, d.riverJobID, true)
	if err != nil {
		return Report{}, ErrUnavailable
	}
	for _, j := range jobs {
		if j.state == rivertype.JobStateRunning {
			return Report{}, ErrRunning
		}
	}
	prior, err := loadDecisions(ctx, tx, a.DeliveryID)
	if err != nil {
		return Report{}, ErrUnavailable
	}

	if rep, done, err := replayAcceptedDelivery(a, d, jobs, primary, prior, verified); err != nil || done {
		return rep, err
	}

	jobID, jobState, jobAttempt := primaryJobSnapshot(primary)
	if d.status != a.ExpectedStatus || d.attemptCount != a.ExpectedAttempt ||
		jobState != a.ExpectedJobState || jobAttempt != a.ExpectedJobAttempt {
		return Report{}, ErrIneligible
	}

	verificationMode, replacementID, err := applyMailAction(ctx, tx, d, jobs, primary, prior, a, h, verified)
	if err != nil {
		return Report{}, err
	}
	if err := insertDecision(ctx, tx, a, d, jobID, jobState, jobAttempt, verificationMode, replacementID); err != nil {
		return Report{}, mapWriteError(err)
	}
	return commitAndBuildReport(ctx, tx, a.DeliveryID, replacementID)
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
		if locked != candidate {
			return mailworker.Prepared{}, ErrConflict
		}
		return value, prepareErr
	}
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
	jobs, primary, err := loadJobs(ctx, tx, a.DeliveryID, d.riverJobID, false)
	if err != nil {
		return Report{}, false, ErrUnavailable
	}
	prior, err := loadDecisions(ctx, tx, a.DeliveryID)
	if err != nil {
		return Report{}, false, ErrUnavailable
	}
	report := buildReport(d, primary, len(jobs), prior)
	report.AlreadyApplied = true
	return report, true, nil
}

func replayAcceptedDelivery(a Approval, d deliveryRow, jobs []jobRow, primary *jobRow, prior priorSummary, verified VerifiedMessage) (Report, bool, error) {
	if a.Action != ActionConfirmAccepted || d.status != "accepted" {
		return Report{}, false, nil
	}
	if d.providerMsgID != nil && *d.providerMsgID == a.ProviderMessageID &&
		(d.providerName == nil || *d.providerName == a.ProviderName) &&
		(!a.RequireProviderCheck || (d.dedupeScope != nil && *d.dedupeScope == verified.DedupeScope)) {
		report := buildReport(d, primary, len(jobs), prior)
		report.AlreadyApplied = true
		return report, true, nil
	}
	return Report{}, false, ErrConflict
}

func primaryJobSnapshot(primary *jobRow) (*int64, string, int) {
	if primary == nil {
		return nil, JobStateMissing, 0
	}
	id := primary.id
	return &id, string(primary.state), primary.attempt
}

func applyMailAction(ctx context.Context, tx pgx.Tx, d deliveryRow, jobs []jobRow, primary *jobRow, prior priorSummary, a Approval, h Handler, verified VerifiedMessage) (verificationMode, replacementID string, err error) {
	settleWait := h.DispatchSettleWait
	if settleWait == 0 {
		settleWait = defaultDispatchSettleWait
	}
	switch a.Action {
	case ActionRetry:
		return VerificationNone, "", applyRetry(ctx, tx, d, jobs, primary, prior, a, h)
	case ActionRetryIdempotent:
		return VerificationNone, "", applyRetryIdempotent(ctx, tx, d, jobs, primary, prior, a, h, settleWait)
	case ActionConfirmAccepted:
		verificationMode, err = applyConfirmAccepted(ctx, tx, d, jobs, a, verified)
		return verificationMode, "", err
	case ActionDispose:
		return VerificationNone, "", applyDispose(ctx, tx, d, jobs, prior, settleWait)
	case ActionReissue:
		replacementID, err = applyReissue(ctx, tx, d, jobs, prior, a, h, settleWait)
		return VerificationNone, replacementID, err
	default:
		return "", "", ErrDenied
	}
}

func commitAndBuildReport(ctx context.Context, tx pgx.Tx, deliveryID, replacementID string) (Report, error) {
	updatedDelivery, err := loadDelivery(ctx, tx, deliveryID, false)
	if err != nil {
		return Report{}, ErrUnavailable
	}
	updatedJobs, updatedPrimary, err := loadJobs(ctx, tx, deliveryID, updatedDelivery.riverJobID, false)
	if err != nil {
		return Report{}, ErrUnavailable
	}
	updatedPrior, err := loadDecisions(ctx, tx, deliveryID)
	if err != nil {
		return Report{}, ErrUnavailable
	}
	if err := postgres.Commit(ctx, tx); err != nil {
		if errors.Is(err, postgres.ErrCommitUnknown) {
			return Report{}, ErrOutcomeUnknown
		}
		return Report{}, mapWriteError(err)
	}
	report := buildReport(updatedDelivery, updatedPrimary, len(updatedJobs), updatedPrior)
	if replacementID != "" {
		report.ReplacementDeliveryID = replacementID
	}
	return report, nil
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
		if d.status != a.ExpectedStatus || d.attemptCount != a.ExpectedAttempt {
			return Report{}, mailworker.Delivery{}, ErrIneligible
		}
		return Report{}, d.delivery, nil
	}
	jobs, primary, err := loadJobs(ctx, tx, a.DeliveryID, d.riverJobID, false)
	if err != nil {
		return Report{}, mailworker.Delivery{}, ErrUnavailable
	}
	prior, err := loadDecisions(ctx, tx, a.DeliveryID)
	if err != nil {
		return Report{}, mailworker.Delivery{}, ErrUnavailable
	}
	report := buildReport(d, primary, len(jobs), prior)
	report.AlreadyApplied = true
	return report, mailworker.Delivery{}, nil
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

func applyRetry(ctx context.Context, tx pgx.Tx, d deliveryRow, jobs []jobRow, primary *jobRow, prior priorSummary, a Approval, h Handler) error {
	if prior.hasDispose || prior.hasReissue {
		return ErrConflict
	}
	if prior.hasConfirm {
		return ErrIneligible
	}
	if (d.status != "pending" && d.status != "retryable") || d.hadUncertain() {
		return ErrIneligible
	}
	if primary == nil || !retryableJobState(primary.state) {
		return ErrIneligible
	}
	if hasConflictingSiblingJob(jobs, primary.id) {
		return ErrConflict
	}
	if prior.operatorRetries >= a.Budget {
		return ErrIneligible
	}
	if !d.dbNow.Before(d.delivery.SendBy) {
		return ErrIneligible
	}
	if _, err := verifyEligible(ctx, tx, d.delivery, h); err != nil {
		return err
	}
	return retryRiverJob(ctx, tx, primary)
}

func applyRetryIdempotent(ctx context.Context, tx pgx.Tx, d deliveryRow, jobs []jobRow, primary *jobRow, prior priorSummary, a Approval, h Handler, settleWait time.Duration) error {
	if prior.hasDispose || prior.hasReissue {
		return ErrConflict
	}
	if prior.hasConfirm {
		return ErrIneligible
	}
	if d.status != "uncertain" && d.status != "dispatching" {
		return ErrIneligible
	}
	if primary == nil || !retryableJobState(primary.state) {
		return ErrIneligible
	}
	if hasConflictingSiblingJob(jobs, primary.id) {
		return ErrConflict
	}
	if err := checkDispatchSettled(d, settleWait); err != nil {
		return err
	}
	if prior.operatorRetries >= a.Budget {
		return ErrIneligible
	}
	if !d.dbNow.Before(d.delivery.SendBy) {
		return ErrIneligible
	}
	effectiveUncertain, ok := d.effectiveUncertain()
	if !ok {
		return ErrIneligible
	}
	window := h.Transport.IdempotencyWindow()
	if window <= 0 || d.dbNow.Sub(effectiveUncertain) >= window {
		return ErrIneligible
	}
	currentScope := h.Transport.DedupeScope()
	if d.dedupeScope == nil || *d.dedupeScope == "" || currentScope == "" || *d.dedupeScope != currentScope {
		return ErrIneligible
	}
	req, err := verifyEligible(ctx, tx, d.delivery, h)
	if err != nil {
		return err
	}
	outbound, err := h.Transport.Prepare(req)
	var zeroHash [sha256.Size]byte
	if err != nil || outbound.Send == nil || outbound.RequestSHA256 == zeroHash {
		return ErrIneligible
	}
	if len(d.requestSHA256) != sha256.Size || !bytes.Equal(d.requestSHA256, outbound.RequestSHA256[:]) {
		return ErrIneligible
	}
	if d.status == "dispatching" {
		if _, err := tx.Exec(ctx, `UPDATE app.mail_deliveries
			SET status = 'uncertain',
				active_attempt_id = NULL,
				uncertain_since = COALESCE(uncertain_since, last_attempted_at, first_attempted_at, clock_timestamp()),
				last_error_code = COALESCE(last_error_code, $2)
			WHERE delivery_id = $1`, d.delivery.ID, mailworker.ErrUnconfirmed.Error()); err != nil {
			return mapWriteError(err)
		}
	}
	return retryRiverJob(ctx, tx, primary)
}

func applyConfirmAccepted(ctx context.Context, tx pgx.Tx, d deliveryRow, jobs []jobRow, a Approval, verified VerifiedMessage) (string, error) {
	if d.status != "uncertain" && d.status != "dispatching" && d.status != "needs_reconciliation" {
		return VerificationNone, ErrIneligible
	}
	mode := VerificationOperatorAsserted
	var acceptedAt *time.Time
	if a.RequireProviderCheck {
		if d.dedupeScope == nil || *d.dedupeScope != verified.DedupeScope {
			return VerificationNone, ErrIneligible
		}
		mode = VerificationProviderRetrieved
		if !verified.AcceptedAt.IsZero() {
			ts := verified.AcceptedAt.UTC()
			acceptedAt = &ts
		}
	}
	tag, err := tx.Exec(ctx, `UPDATE app.mail_deliveries
		SET status = 'accepted',
			active_attempt_id = NULL,
			provider_name = $2,
			provider_message_id = $3,
			provider_replayed = COALESCE(provider_replayed, false),
			last_error_code = NULL,
			accepted_at = COALESCE($4::timestamptz, clock_timestamp()),
			finalized_at = COALESCE(finalized_at, clock_timestamp())
		WHERE delivery_id = $1`,
		d.delivery.ID, a.ProviderName, a.ProviderMessageID, acceptedAt)
	if err != nil {
		return VerificationNone, mapWriteError(err)
	}
	if tag.RowsAffected() != 1 {
		return VerificationNone, ErrIneligible
	}
	if err := cancelOpenJobs(ctx, tx, jobs); err != nil {
		return VerificationNone, err
	}
	return mode, nil
}

func applyDispose(ctx context.Context, tx pgx.Tx, d deliveryRow, jobs []jobRow, prior priorSummary, settleWait time.Duration) error {
	if prior.hasDispose || prior.hasReissue {
		return ErrConflict
	}
	if d.status == "accepted" || d.status == "cancelled" {
		return ErrIneligible
	}
	if err := checkDispatchSettled(d, settleWait); err != nil {
		return err
	}
	switch d.status {
	case "pending", "retryable":
		if d.uncertainSince != nil {
			return ErrIneligible
		}
		if _, err := tx.Exec(ctx, `UPDATE app.mail_deliveries
			SET status = 'cancelled',
				active_attempt_id = NULL,
				cancel_reason = 'operator_disposed',
				last_error_code = NULL,
				finalized_at = clock_timestamp()
			WHERE delivery_id = $1`, d.delivery.ID); err != nil {
			return mapWriteError(err)
		}
	case "uncertain", "dispatching":
		if _, err := tx.Exec(ctx, `UPDATE app.mail_deliveries
			SET status = 'needs_reconciliation',
				active_attempt_id = NULL,
				uncertain_since = COALESCE(uncertain_since, last_attempted_at, first_attempted_at, clock_timestamp()),
				last_error_code = COALESCE(last_error_code, $2),
				finalized_at = COALESCE(finalized_at, clock_timestamp())
			WHERE delivery_id = $1`, d.delivery.ID, mailworker.ErrReconciliationRequired.Error()); err != nil {
			return mapWriteError(err)
		}
	case "failed_permanent", "needs_reconciliation":
	default:
		return ErrIneligible
	}
	return cancelOpenJobs(ctx, tx, jobs)
}

func applyReissue(ctx context.Context, tx pgx.Tx, d deliveryRow, jobs []jobRow, prior priorSummary, a Approval, h Handler, settleWait time.Duration) (string, error) {
	if prior.hasDispose || prior.hasReissue {
		return "", ErrConflict
	}
	if d.status == "accepted" {
		return "", ErrIneligible
	}
	if d.hadUncertain() && !a.RiskAcknowledged {
		return "", ErrDenied
	}
	if err := checkDispatchSettled(d, settleWait); err != nil {
		return "", err
	}
	if (d.status == "pending" || d.status == "retryable") && d.dbNow.Before(d.delivery.SendBy) {
		return "", ErrIneligible
	}
	if !a.ReissueSendBy.After(d.dbNow) {
		return "", ErrIneligible
	}
	newVer := d.delivery.TemplateVersion
	if a.ReissueTemplateVer > 0 {
		if a.ReissueTemplateVer < d.delivery.TemplateVersion {
			return "", ErrIneligible
		}
		newVer = a.ReissueTemplateVer
	}
	candidate := d.delivery
	candidate.TemplateVersion = newVer
	candidate.SendBy = a.ReissueSendBy.UTC()
	if _, err := verifyEligible(ctx, tx, candidate, h); err != nil {
		return "", err
	}
	switch d.status {
	case "pending", "retryable":
		if _, err := tx.Exec(ctx, `UPDATE app.mail_deliveries
			SET status = 'cancelled',
				active_attempt_id = NULL,
				cancel_reason = 'expired',
				last_error_code = NULL,
				finalized_at = clock_timestamp()
			WHERE delivery_id = $1`, d.delivery.ID); err != nil {
			return "", mapWriteError(err)
		}
	case "uncertain", "dispatching":
		if _, err := tx.Exec(ctx, `UPDATE app.mail_deliveries
			SET status = 'needs_reconciliation',
				active_attempt_id = NULL,
				uncertain_since = COALESCE(uncertain_since, last_attempted_at, first_attempted_at, clock_timestamp()),
				last_error_code = COALESCE(last_error_code, $2),
				finalized_at = COALESCE(finalized_at, clock_timestamp())
			WHERE delivery_id = $1`, d.delivery.ID, mailworker.ErrReconciliationRequired.Error()); err != nil {
			return "", mapWriteError(err)
		}
	case "cancelled", "failed_permanent", "needs_reconciliation":
	default:
		return "", ErrIneligible
	}
	if err := cancelOpenJobs(ctx, tx, jobs); err != nil {
		return "", err
	}
	inserter, err := jobenqueue.NewInserter()
	if err != nil {
		return "", ErrUnavailable
	}
	newDeliveryID, inserted, err := mailenqueue.RecordTx(ctx, tx, inserter, mailenqueue.Spec{
		DeliveryKey:     "reissue:" + a.ID,
		SourceKind:      d.delivery.SourceKind,
		SourceID:        d.delivery.SourceID,
		TemplateName:    d.delivery.TemplateName,
		TemplateVersion: newVer,
		SendBy:          a.ReissueSendBy.UTC(),
	})
	if err != nil {
		return "", mapWriteError(err)
	}
	if !inserted || newDeliveryID == "" {
		return "", ErrConflict
	}
	return newDeliveryID, nil
}

func checkDispatchSettled(d deliveryRow, settleWait time.Duration) error {
	if d.status != "dispatching" {
		return nil
	}
	if d.lastAttemptedAt == nil || d.dbNow.Sub(*d.lastAttemptedAt) < settleWait {
		return ErrRunning
	}
	return nil
}

func verifyEligible(ctx context.Context, tx pgx.Tx, d mailworker.Delivery, h Handler) (mailworker.ProviderRequest, error) {
	prepared, err := h.Prepare(ctx, tx, d)
	if err != nil {
		if errors.Is(err, ErrConflict) {
			return mailworker.ProviderRequest{}, ErrConflict
		}
		if errors.Is(err, mailtemplate.ErrUnknown) || errors.Is(err, mailtemplate.ErrInvalid) {
			return mailworker.ProviderRequest{}, ErrIneligible
		}
		return mailworker.ProviderRequest{}, ErrUnavailable
	}
	if prepared.RetryErr != nil || !prepared.Eligible {
		return mailworker.ProviderRequest{}, ErrIneligible
	}
	req, err := mailworker.BuildRequest(d, prepared)
	if err != nil {
		return mailworker.ProviderRequest{}, ErrIneligible
	}
	return req, nil
}

func retryRiverJob(ctx context.Context, tx pgx.Tx, primary *jobRow) error {
	client, err := jobenqueue.NewInserter()
	if err != nil {
		return ErrUnavailable
	}
	_, err = jobrepair.RetryTx(ctx, tx, client, jobrepair.Target{
		ID:      primary.id,
		Kind:    mailenqueue.Kind,
		Queue:   mailenqueue.Queue,
		Attempt: primary.attempt,
	})
	switch {
	case err == nil:
		return nil
	case errors.Is(err, jobrepair.ErrRunning):
		return ErrRunning
	case errors.Is(err, jobrepair.ErrNotFound), errors.Is(err, jobrepair.ErrMismatch):
		return ErrIneligible
	default:
		return ErrUnavailable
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

func loadDelivery(ctx context.Context, tx pgx.Tx, deliveryID string, forUpdate bool) (deliveryRow, error) {
	query := `SELECT delivery_key, source_kind, source_id::text, template_name, template_version,
		send_by, status, dedupe_scope, request_sha256, active_attempt_id::text,
		attempt_count, first_attempted_at, last_attempted_at, uncertain_since,
		provider_name, provider_message_id, provider_replayed, cancel_reason,
		last_error_code, river_job_id, created_at, accepted_at, finalized_at,
		clock_timestamp()
		FROM app.mail_deliveries
		WHERE delivery_id = $1`
	if forUpdate {
		query += ` FOR UPDATE`
	}
	var d deliveryRow
	d.delivery.ID = deliveryID
	err := tx.QueryRow(ctx, query, deliveryID).Scan(
		&d.delivery.DeliveryKey, &d.delivery.SourceKind, &d.delivery.SourceID,
		&d.delivery.TemplateName, &d.delivery.TemplateVersion, &d.delivery.SendBy,
		&d.status, &d.dedupeScope, &d.requestSHA256, &d.activeAttemptID,
		&d.attemptCount, &d.firstAttemptedAt, &d.lastAttemptedAt, &d.uncertainSince,
		&d.providerName, &d.providerMsgID, &d.providerReplayed, &d.cancelReason,
		&d.lastErrorCode, &d.riverJobID, &d.createdAt, &d.acceptedAt, &d.finalizedAt,
		&d.dbNow,
	)
	return d, err
}

func loadJobs(ctx context.Context, tx pgx.Tx, deliveryID string, recordedJobID *int64, forUpdate bool) ([]jobRow, *jobRow, error) {
	query := `SELECT id, state::text, attempt, max_attempts, scheduled_at, finalized_at, metadata
		FROM app.river_job
		WHERE kind = $1 AND queue = $2 AND args @> jsonb_build_object('delivery_id', $3::text)
		ORDER BY id ASC`
	if forUpdate {
		query += ` FOR UPDATE`
	}
	rows, err := tx.Query(ctx, query, mailenqueue.Kind, mailenqueue.Queue, deliveryID)
	if err != nil {
		return nil, nil, err
	}
	list, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (jobRow, error) {
		var j jobRow
		err := row.Scan(&j.id, &j.state, &j.attempt, &j.maxAttempts, &j.scheduledAt, &j.finalizedAt, &j.metadata)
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

func loadDecisions(ctx context.Context, tx pgx.Tx, deliveryID string) (priorSummary, error) {
	rows, err := tx.Query(ctx, `SELECT decision_id::text AS decision_id, action, actor, reason, dependent_outcome,
		evidence_ref, risk_acknowledged, prior_status, prior_job_state, prior_attempt_count,
		prior_job_attempt, COALESCE(provider_name, '') AS provider_name, COALESCE(provider_message_id, '') AS provider_message_id,
		verification_mode, COALESCE(replacement_delivery_id::text, '') AS replacement_delivery_id, decided_at
		FROM app.mail_delivery_recovery
		WHERE delivery_id = $1
		ORDER BY decided_at ASC, decision_id ASC`, deliveryID)
	if err != nil {
		return priorSummary{}, err
	}
	var s priorSummary
	s.records, err = pgx.AppendRows(s.records, rows, pgx.RowToStructByName[DecisionRecord])
	if err != nil {
		return priorSummary{}, err
	}
	for _, r := range s.records {
		switch r.Action {
		case ActionRetry, ActionRetryIdempotent:
			s.operatorRetries++
		case ActionDispose:
			s.hasDispose = true
		case ActionReissue:
			s.hasReissue = true
			s.replacementDelID = r.ReplacementDeliveryID
		case ActionConfirmAccepted:
			s.hasConfirm = true
		}
	}
	return s, nil
}

type recordedDecision struct {
	DeliveryID            string
	Action                string
	Actor                 string
	Reason                string
	DependentOutcome      string
	EvidenceRef           string
	RiskAcknowledged      bool
	PriorStatus           string
	PriorJobState         string
	PriorAttemptCount     int64
	PriorJobAttempt       int
	ProviderName          string
	ProviderMessageID     string
	VerificationMode      string
	ReplacementDeliveryID string
	OrigTemplateVer       int64
	ReplTemplateVer       *int64
	ReplSendBy            *time.Time
}

func loadDecisionByID(ctx context.Context, tx pgx.Tx, decisionID string) (recordedDecision, bool, error) {
	rows, err := tx.Query(ctx, `SELECT r.delivery_id::text AS delivery_id, r.action, r.actor, r.reason, r.dependent_outcome,
		r.evidence_ref, r.risk_acknowledged, r.prior_status, r.prior_job_state,
		r.prior_attempt_count, r.prior_job_attempt,
		COALESCE(r.provider_name, '') AS provider_name, COALESCE(r.provider_message_id, '') AS provider_message_id,
		r.verification_mode, COALESCE(r.replacement_delivery_id::text, '') AS replacement_delivery_id,
		orig.template_version AS orig_template_ver, repl.template_version AS repl_template_ver, repl.send_by AS repl_send_by
		FROM app.mail_delivery_recovery r
		JOIN app.mail_deliveries orig ON orig.delivery_id = r.delivery_id
		LEFT JOIN app.mail_deliveries repl ON repl.delivery_id = r.replacement_delivery_id
		WHERE r.decision_id = $1`, decisionID)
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
	if r.DeliveryID != a.DeliveryID ||
		r.Action != a.Action ||
		r.Actor != a.Actor ||
		r.Reason != a.Reason ||
		r.DependentOutcome != a.DependentOutcome ||
		r.EvidenceRef != a.EvidenceRef ||
		r.RiskAcknowledged != a.RiskAcknowledged ||
		r.PriorStatus != a.ExpectedStatus ||
		r.PriorJobState != a.ExpectedJobState ||
		r.PriorAttemptCount != a.ExpectedAttempt ||
		r.PriorJobAttempt != a.ExpectedJobAttempt ||
		r.ProviderName != a.ProviderName ||
		r.ProviderMessageID != a.ProviderMessageID {
		return false
	}
	switch a.Action {
	case ActionConfirmAccepted:
		wantMode := VerificationOperatorAsserted
		if a.RequireProviderCheck {
			wantMode = VerificationProviderRetrieved
		}
		if r.VerificationMode != wantMode {
			return false
		}
	case ActionReissue:
		wantVer := r.OrigTemplateVer
		if a.ReissueTemplateVer > 0 {
			wantVer = a.ReissueTemplateVer
		}
		if r.ReplTemplateVer == nil || *r.ReplTemplateVer != wantVer {
			return false
		}
		if r.ReplSendBy == nil || !r.ReplSendBy.Equal(a.ReissueSendBy.UTC().Truncate(time.Microsecond)) {
			return false
		}
	}
	return true
}

func insertDecision(ctx context.Context, tx pgx.Tx, a Approval, d deliveryRow, jobID *int64, jobState string, jobAttempt int, verificationMode, replacementID string) error {
	var provName, provMsgID *string
	if a.ProviderName != "" {
		v := a.ProviderName
		provName = &v
	}
	if a.ProviderMessageID != "" {
		v := a.ProviderMessageID
		provMsgID = &v
	}
	var replUUID *uuid.UUID
	if replacementID != "" {
		parsed, err := uuid.Parse(replacementID)
		if err != nil {
			return ErrUnavailable
		}
		replUUID = &parsed
	}
	_, err := tx.Exec(ctx, `INSERT INTO app.mail_delivery_recovery
		(decision_id, delivery_id, river_job_id, action, actor, reason, dependent_outcome,
		 evidence_ref, risk_acknowledged, prior_status, prior_job_state, prior_attempt_count,
		 prior_job_attempt, provider_name, provider_message_id, verification_mode, replacement_delivery_id)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17)`,
		a.ID, d.delivery.ID, jobID, a.Action, a.Actor, a.Reason, a.DependentOutcome,
		a.EvidenceRef, a.RiskAcknowledged, d.status, jobState, d.attemptCount,
		jobAttempt, provName, provMsgID, verificationMode, replUUID)
	return err
}

func mapWriteError(err error) error {
	if pg, ok := errors.AsType[*pgconn.PgError](err); ok && pg.Code == pgerrcode.UniqueViolation {
		return ErrConflict
	}
	return ErrUnavailable
}

func buildReport(d deliveryRow, primary *jobRow, jobCount int, prior priorSummary) Report {
	r := Report{
		DeliveryID:            d.delivery.ID,
		DeliveryKey:           d.delivery.DeliveryKey,
		SourceKind:            d.delivery.SourceKind,
		SourceID:              d.delivery.SourceID,
		TemplateName:          d.delivery.TemplateName,
		TemplateVersion:       d.delivery.TemplateVersion,
		SendBy:                d.delivery.SendBy,
		Status:                d.status,
		AttemptCount:          d.attemptCount,
		FirstAttemptedAt:      d.firstAttemptedAt,
		LastAttemptedAt:       d.lastAttemptedAt,
		UncertainSince:        d.uncertainSince,
		HadUncertain:          d.hadUncertain(),
		WithinSendWindow:      d.dbNow.Before(d.delivery.SendBy),
		ProviderReplayed:      d.providerReplayed,
		JobState:              JobStateMissing,
		JobCount:              jobCount,
		OperatorRetries:       prior.operatorRetries,
		Closed:                d.status == "accepted" || d.status == "cancelled" || prior.hasDispose || prior.hasReissue,
		ReplacementDeliveryID: prior.replacementDelID,
		DuplicateRisk:         d.status == "accepted" && prior.hasReissue,
		Decisions:             prior.records,
	}
	if d.dedupeScope != nil {
		r.DedupeScope = *d.dedupeScope
	}
	if d.providerName != nil {
		r.ProviderName = *d.providerName
	}
	if d.providerMsgID != nil {
		r.ProviderMessageID = *d.providerMsgID
	}
	if d.cancelReason != nil {
		r.CancelReason = *d.cancelReason
	}
	if d.lastErrorCode != nil {
		r.LastErrorCode = mailworker.ReportErrorCode(*d.lastErrorCode)
	}
	if d.riverJobID != nil {
		r.RiverJobID = *d.riverJobID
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

func populateDiagnostics(ctx context.Context, tx pgx.Tx, d deliveryRow, h Handler, r *Report) {
	if h.Transport != nil {
		currentScope := h.Transport.DedupeScope()
		if d.hadUncertain() {
			r.ScopeMatches = new(d.dedupeScope != nil && *d.dedupeScope != "" && currentScope != "" && *d.dedupeScope == currentScope)
		} else if d.dedupeScope != nil && *d.dedupeScope != "" && currentScope != "" {
			r.ScopeMatches = new(*d.dedupeScope == currentScope)
		}
		if effective, ok := d.effectiveUncertain(); ok && d.hadUncertain() {
			window := h.Transport.IdempotencyWindow()
			r.WithinDedupeWindow = new(window > 0 && d.dbNow.Sub(effective) < window)
		}
	}
	if h.Prepare == nil {
		return
	}
	prepared, err := h.Prepare(ctx, tx, d.delivery)
	if err != nil {
		r.Eligible = new(false)
		if errors.Is(err, mailtemplate.ErrUnknown) || errors.Is(err, mailtemplate.ErrInvalid) {
			r.EligibilityReason = mailworker.ErrRenderFailed.Error()
		} else {
			r.EligibilityReason = mailworker.ErrUnavailable.Error()
		}
		return
	}
	if prepared.RetryErr != nil {
		r.Eligible = new(false)
		if errors.Is(prepared.RetryErr, mailworker.ErrRecipientMissing) {
			r.EligibilityReason = mailworker.ErrRecipientMissing.Error()
		} else {
			r.EligibilityReason = mailworker.ErrUnavailable.Error()
		}
		return
	}
	if !prepared.Eligible {
		r.Eligible = new(false)
		reason := strings.TrimSpace(prepared.CancelReason)
		if reason == "" {
			reason = "ineligible"
		}
		r.EligibilityReason = reason
		return
	}
	req, err := mailworker.BuildRequest(d.delivery, prepared)
	if err != nil {
		r.Eligible = new(false)
		r.EligibilityReason = mailworker.ErrRenderFailed.Error()
		return
	}
	r.Eligible = new(true)
	if h.Transport != nil && len(d.requestSHA256) == sha256.Size {
		outbound, err := h.Transport.Prepare(req)
		if err == nil {
			r.HashMatches = new(bytes.Equal(d.requestSHA256, outbound.RequestSHA256[:]))
		}
	}
}
