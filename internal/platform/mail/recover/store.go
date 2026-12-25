package mailrecover

import (
	"context"
	"encoding/json/v2"
	"errors"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/riverqueue/river/rivertype"

	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/runtime/strict"
)

type deliveryRow struct {
	delivery         mailworker.Delivery
	status           deliveryStatus
	dedupeScope      string
	requestSHA256    []byte
	attemptCount     int64
	firstAttemptedAt *time.Time
	lastAttemptedAt  *time.Time
	uncertainSince   *time.Time
	providerName     string
	providerMsgID    string
	providerReplayed *bool
	cancelReason     string
	lastErrorCode    string
	riverJobID       *int64
	dbNow            time.Time
}

func (d deliveryRow) hadUncertain() bool {
	return d.status.isUncertain() || d.uncertainSince != nil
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

type jobSnapshot struct {
	id      *int64
	state   string
	attempt int
}

type priorSummary struct {
	records          []DecisionRecord
	operatorRetries  int64
	hasDispose       bool
	hasReissue       bool
	hasConfirm       bool
	replacementDelID string
}

type deliveryState struct {
	delivery deliveryRow
	jobs     []jobRow
	primary  *jobRow
	prior    priorSummary
}

func (s deliveryState) primaryJobSnapshot() jobSnapshot {
	if s.primary == nil {
		return jobSnapshot{state: JobStateMissing}
	}
	return jobSnapshot{
		id:      new(s.primary.id),
		state:   string(s.primary.state),
		attempt: s.primary.attempt,
	}
}

func (s deliveryState) hasRunningJob() bool {
	for _, j := range s.jobs {
		if j.state == rivertype.JobStateRunning {
			return true
		}
	}
	return false
}

func loadDeliveryDetails(ctx context.Context, tx pgx.Tx, d deliveryRow, lockJobs bool) (deliveryState, error) {
	jobs, primary, err := loadJobs(ctx, tx, d.delivery.ID, d.riverJobID, lockJobs)
	if err != nil {
		return deliveryState{}, err
	}
	prior, err := loadDecisions(ctx, tx, d.delivery.ID)
	if err != nil {
		return deliveryState{}, err
	}
	return deliveryState{
		delivery: d,
		jobs:     jobs,
		primary:  primary,
		prior:    prior,
	}, nil
}

func loadDeliveryState(ctx context.Context, tx pgx.Tx, deliveryID string, forUpdate bool) (deliveryState, error) {
	d, err := loadDelivery(ctx, tx, deliveryID, forUpdate)
	if err != nil {
		return deliveryState{}, err
	}
	return loadDeliveryDetails(ctx, tx, d, forUpdate)
}

func loadDelivery(ctx context.Context, tx pgx.Tx, deliveryID string, forUpdate bool) (deliveryRow, error) {
	query := `SELECT delivery_key, source_kind, source_id::text, template_name, template_version,
		send_by, status, COALESCE(dedupe_scope, ''), request_sha256,
		attempt_count, first_attempted_at, last_attempted_at, uncertain_since,
		COALESCE(provider_name, ''), COALESCE(provider_message_id, ''), provider_replayed,
		COALESCE(cancel_reason, ''), COALESCE(last_error_code, ''), river_job_id,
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
		&d.status, &d.dedupeScope, &d.requestSHA256,
		&d.attemptCount, &d.firstAttemptedAt, &d.lastAttemptedAt, &d.uncertainSince,
		&d.providerName, &d.providerMsgID, &d.providerReplayed,
		&d.cancelReason, &d.lastErrorCode, &d.riverJobID,
		&d.dbNow,
	)
	return d, err
}

func loadJobs(ctx context.Context, tx pgx.Tx, deliveryID string, recordedJobID *int64, forUpdate bool) ([]jobRow, *jobRow, error) {
	query := `SELECT id, state::text, attempt, max_attempts, metadata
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
	DeliveryID        string
	Action            string
	Actor             string
	Reason            string
	DependentOutcome  string
	EvidenceRef       string
	RiskAcknowledged  bool
	PriorStatus       string
	PriorJobState     string
	PriorAttemptCount int64
	PriorJobAttempt   int
	ProviderName      string
	ProviderMessageID string
	VerificationMode  string
	OrigTemplateVer   int64
	ReplTemplateVer   *int64
	ReplSendBy        *time.Time
}

func loadDecisionByID(ctx context.Context, tx pgx.Tx, decisionID string) (recordedDecision, bool, error) {
	rows, err := tx.Query(ctx, `SELECT r.delivery_id::text AS delivery_id, r.action, r.actor, r.reason, r.dependent_outcome,
		r.evidence_ref, r.risk_acknowledged, r.prior_status, r.prior_job_state,
		r.prior_attempt_count, r.prior_job_attempt,
		COALESCE(r.provider_name, '') AS provider_name, COALESCE(r.provider_message_id, '') AS provider_message_id,
		r.verification_mode,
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

func (r *recoveryTx) insertDecision(ctx context.Context, snap jobSnapshot, outcome actionOutcome) error {
	a := r.approval
	d := r.state.delivery
	if outcome.replacementID != "" && !strict.ValidUUID(outcome.replacementID) {
		return ErrUnavailable
	}
	_, err := r.tx.Exec(ctx, `INSERT INTO app.mail_delivery_recovery
		(decision_id, delivery_id, river_job_id, action, actor, reason, dependent_outcome,
		 evidence_ref, risk_acknowledged, prior_status, prior_job_state, prior_attempt_count,
		 prior_job_attempt, provider_name, provider_message_id, verification_mode, replacement_delivery_id)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,NULLIF($14,''),NULLIF($15,''),$16,NULLIF($17,'')::uuid)`,
		a.ID, d.delivery.ID, snap.id, a.Action, a.Actor, a.Reason, a.DependentOutcome,
		a.EvidenceRef, a.RiskAcknowledged, string(d.status), snap.state, d.attemptCount,
		snap.attempt, a.ProviderName, a.ProviderMessageID, outcome.verificationMode, outcome.replacementID)
	return err
}

func mapWriteError(err error) error {
	if pg, ok := errors.AsType[*pgconn.PgError](err); ok && pg.Code == pgerrcode.UniqueViolation {
		return ErrConflict
	}
	return ErrUnavailable
}
