package mailworker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/mail"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	jobs "example.com/backend/internal/platform/jobs/enqueue"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	mailtemplate "example.com/backend/internal/platform/mail/template"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/correlation"
)

const (
	defaultPrepareTimeout = 1500 * time.Millisecond
	maxPrepareTimeout     = 3 * time.Second
	defaultSendTimeout    = 5 * time.Second
	maxSendTimeout        = 7 * time.Second
	maxWorkTimeout        = 8500 * time.Millisecond
	DefaultSoftStop       = 6 * time.Second
	DefaultDrain          = 8 * time.Second
	DefaultShutdown       = 10 * time.Second
)

type OutcomeKind int

const (
	OutcomeRejectedPermanent OutcomeKind = iota + 1
	OutcomeRetryableConfig
	OutcomeRateLimited
	OutcomeUnavailable
	OutcomeConcurrent
	OutcomeConflict
	OutcomeUnconfirmed
	OutcomeInvalidReply
)

type SendError struct {
	Kind OutcomeKind
	Code error
}

func (e *SendError) Error() string {
	if e == nil || e.Code == nil {
		return jobs.ErrMailUnconfirmed.Error()
	}
	return e.Code.Error()
}

func (e *SendError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Code
}

type ProviderRequest struct {
	IdempotencyKey string `json:"idempotency_key"`
	To             string `json:"to"`
	Subject        string `json:"subject"`
	Text           string `json:"text"`
	HTML           string `json:"html"`
	ReplyTo        string `json:"reply_to,omitempty"`
	ReferenceID    string `json:"reference_id"`
	TemplateTag    string `json:"template_tag"`
}

type Outbound struct {
	RequestSHA256 [sha256.Size]byte
	Send          func(ctx context.Context) (SendResult, error)
}

type SendResult struct {
	ProviderName      string
	ProviderMessageID string
	Replayed          bool
}

type Transport interface {
	DedupeScope() string
	IdempotencyWindow() time.Duration
	Prepare(req ProviderRequest) (Outbound, error)
}

type Delivery struct {
	ID              string
	DeliveryKey     string
	SourceKind      string
	SourceID        string
	TemplateName    string
	TemplateVersion int64
	SendBy          time.Time
}

type Prepared struct {
	Eligible     bool
	RetryErr     error
	CancelReason string
	To           string
	ReplyTo      string
	Subject      string
	Text         string
	HTML         string
}

func Ready(to string, rendered mailtemplate.Rendered) Prepared {
	return Prepared{
		Eligible: true,
		To:       to,
		Subject:  rendered.Subject,
		Text:     rendered.Text,
		HTML:     rendered.HTML,
	}
}

func Cancel(reason string) Prepared {
	return Prepared{
		Eligible:     false,
		CancelReason: reason,
	}
}

func Retry(err error) Prepared {
	if err == nil {
		err = jobs.ErrMailUnavailable
	}
	return Prepared{RetryErr: err}
}

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	var ok bool
	err := pool.QueryRow(ctx, `SELECT has_table_privilege('app.mail_deliveries', 'SELECT')
		AND (SELECT bool_and(has_column_privilege('app.mail_deliveries', col, 'UPDATE'))
			FROM unnest(ARRAY['status','dedupe_scope','request_sha256','active_attempt_id','attempt_count',
				'first_attempted_at','last_attempted_at','uncertain_since',
				'provider_name','provider_message_id','provider_replayed',
				'cancel_reason','last_error_code','river_job_id','accepted_at','finalized_at']) AS col)`).Scan(&ok)
	if err != nil || !ok {
		return jobs.ErrAccess
	}
	return nil
}

type Worker struct {
	river.WorkerDefaults[mailenqueue.Args]
	Pool           *pgxpool.Pool
	Transport      Transport
	Prepare        func(ctx context.Context, d Delivery) (Prepared, error)
	PrepareTx      func(ctx context.Context, tx pgx.Tx, d Delivery) (Prepared, error)
	PrepareTimeout time.Duration
	SendTimeout    time.Duration
}

func (w *Worker) prepareTimeout() time.Duration {
	if w.PrepareTimeout == 0 {
		return defaultPrepareTimeout
	}
	return w.PrepareTimeout
}

func (w *Worker) sendTimeout() time.Duration {
	if w.SendTimeout == 0 {
		return defaultSendTimeout
	}
	return w.SendTimeout
}

func (w *Worker) ValidateWorker() error {
	if w == nil || w.Pool == nil || w.Transport == nil || (w.Prepare == nil) == (w.PrepareTx == nil) {
		return jobs.ErrRegistry
	}
	if w.PrepareTimeout < 0 || w.PrepareTimeout > maxPrepareTimeout {
		return jobs.ErrRegistry
	}
	if w.SendTimeout < 0 || w.SendTimeout > maxSendTimeout {
		return jobs.ErrRegistry
	}
	if w.prepareTimeout()+w.sendTimeout() > maxWorkTimeout {
		return jobs.ErrRegistry
	}
	if w.Transport.IdempotencyWindow() < 0 {
		return jobs.ErrRegistry
	}
	scope := w.Transport.DedupeScope()
	if !cleanScope(scope) {
		return jobs.ErrRegistry
	}
	if w.Transport.IdempotencyWindow() > 0 && scope == "" {
		return jobs.ErrRegistry
	}
	return nil
}

func cleanScope(s string) bool {
	if s == "" {
		return true
	}
	if len(s) > 512 || strings.TrimSpace(s) != s || !utf8.ValidString(s) {
		return false
	}
	return strings.IndexFunc(s, unicode.IsControl) < 0
}

type claimResult struct {
	done      bool
	attemptID uuid.UUID
	send      func(ctx context.Context) (SendResult, error)
}

type preflightResult struct {
	delivery    Delivery
	skipPrepare bool
}

type preparedOutcome struct {
	skipped      bool
	abortErr     error
	renderFailed bool
	retryErr     error
	cancelReason string
	outbound     Outbound
}

func (w *Worker) Work(ctx context.Context, job *river.Job[mailenqueue.Args]) error {
	ctx, span := startAttempt(ctx, job.Metadata, job.Attempt > 1)
	defer span.End()
	if err := w.ValidateWorker(); err != nil {
		return err
	}
	deliveryID, err := uuid.Parse(job.Args.DeliveryID)
	if err != nil || deliveryID == uuid.Nil || deliveryID.String() != job.Args.DeliveryID || job.Queue != mailenqueue.Queue {
		return river.JobCancel(jobs.ErrMailRejected)
	}
	var outcome preparedOutcome
	if w.Prepare != nil {
		pre, err := w.preflight(ctx, deliveryID)
		if err != nil {
			return err
		}
		if pre.skipPrepare {
			outcome.skipped = true
		} else {
			prepCtx, cancelPrep := context.WithTimeout(ctx, w.prepareTimeout())
			prepared, err := w.Prepare(prepCtx, pre.delivery)
			cancelPrep()
			outcome = w.prepareOutbound(pre.delivery, prepared, err)
			if outcome.abortErr != nil {
				return preSendError(ctx, outcome.abortErr)
			}
		}
	}
	claim, err := w.beginAttempt(ctx, job, deliveryID, outcome)
	if err != nil || claim.done {
		return err
	}
	sendCtx, cancel := context.WithTimeout(ctx, w.sendTimeout())
	res, sendErr := claim.send(sendCtx)
	cancel()
	return w.finishAttempt(ctx, job, deliveryID, claim.attemptID, res, sendErr)
}

func (w *Worker) preflight(ctx context.Context, deliveryID uuid.UUID) (preflightResult, error) {
	var (
		d              Delivery
		status         string
		firstAttempted *time.Time
		lastAttempted  *time.Time
		uncertainSince *time.Time
		dbNow          time.Time
	)
	d.ID = deliveryID.String()
	err := w.Pool.QueryRow(ctx, `SELECT delivery_key, source_kind, source_id::text, template_name,
			template_version, send_by, status, first_attempted_at,
			last_attempted_at, uncertain_since, clock_timestamp()
		FROM app.mail_deliveries
		WHERE delivery_id = $1`, deliveryID).Scan(
		&d.DeliveryKey, &d.SourceKind, &d.SourceID, &d.TemplateName,
		&d.TemplateVersion, &d.SendBy, &status, &firstAttempted,
		&lastAttempted, &uncertainSince, &dbNow,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return preflightResult{}, river.JobCancel(jobs.ErrMailRejected)
	}
	if err != nil {
		return preflightResult{}, preSendError(ctx, err)
	}
	switch status {
	case "accepted", "cancelled":
		return preflightResult{delivery: d, skipPrepare: true}, nil
	case "failed_permanent":
		return preflightResult{}, river.JobCancel(jobs.ErrMailRejected)
	case "needs_reconciliation":
		return preflightResult{}, river.JobCancel(jobs.ErrMailReconciliationRequired)
	}
	hadUncertain, effectiveUncertain := uncertainState(status, firstAttempted, lastAttempted, uncertainSince, dbNow)
	if !dbNow.Before(d.SendBy) {
		return preflightResult{delivery: d, skipPrepare: true}, nil
	}
	if hadUncertain {
		window := w.Transport.IdempotencyWindow()
		if window <= 0 || dbNow.Sub(effectiveUncertain) >= window {
			return preflightResult{delivery: d, skipPrepare: true}, nil
		}
	}
	return preflightResult{delivery: d}, nil
}

func uncertainState(status string, firstAttempted, lastAttempted, uncertainSince *time.Time, dbNow time.Time) (bool, time.Time) {
	hadUncertain := status == "uncertain" || status == "dispatching" || uncertainSince != nil
	if !hadUncertain {
		return false, time.Time{}
	}
	switch {
	case uncertainSince != nil:
		return true, *uncertainSince
	case lastAttempted != nil:
		return true, *lastAttempted
	case firstAttempted != nil:
		return true, *firstAttempted
	default:
		return true, dbNow
	}
}

func (w *Worker) prepareOutbound(d Delivery, prepared Prepared, err error) preparedOutcome {
	if err != nil {
		if errors.Is(err, mailtemplate.ErrUnknown) || errors.Is(err, mailtemplate.ErrInvalid) {
			return preparedOutcome{renderFailed: true}
		}
		return preparedOutcome{abortErr: err}
	}
	if prepared.RetryErr != nil {
		return preparedOutcome{retryErr: safePrepareRetryError(prepared.RetryErr)}
	}
	if !prepared.Eligible {
		reason := strings.TrimSpace(prepared.CancelReason)
		if reason == "" {
			reason = "ineligible"
		}
		return preparedOutcome{cancelReason: reason}
	}
	req, err := BuildRequest(d, prepared)
	if err != nil {
		return preparedOutcome{renderFailed: true}
	}
	outbound, err := w.Transport.Prepare(req)
	var zeroHash [sha256.Size]byte
	if err != nil || outbound.Send == nil || outbound.RequestSHA256 == zeroHash {
		return preparedOutcome{renderFailed: true}
	}
	return preparedOutcome{outbound: outbound}
}

type lockedDelivery struct {
	delivery       Delivery
	status         string
	savedScope     *string
	savedHash      []byte
	firstAttempted *time.Time
	lastAttempted  *time.Time
	uncertainSince *time.Time
	dbNow          time.Time
}

func (w *Worker) beginAttempt(ctx context.Context, job *river.Job[mailenqueue.Args], deliveryID uuid.UUID, outcome preparedOutcome) (claimResult, error) {
	tx, err := w.Pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return claimResult{}, preSendError(ctx, err)
	}
	defer func() { _ = postgres.Rollback(ctx, tx) }()

	row, err := lockDeliveryForAttempt(ctx, tx, deliveryID)
	if err != nil {
		return claimResult{}, err
	}
	if res, handled, err := handleTerminalDelivery(ctx, tx, job, row.status); handled {
		return res, err
	}

	hadUncertain, effectiveUncertain := uncertainState(row.status, row.firstAttempted, row.lastAttempted, row.uncertainSince, row.dbNow)
	if res, handled, err := w.checkAttemptDeadlines(ctx, tx, job, deliveryID, row, hadUncertain, effectiveUncertain); handled {
		return res, err
	}

	outcome, err = w.resolvePreparedOutcome(ctx, tx, row.delivery, outcome)
	if err != nil {
		return claimResult{}, err
	}
	if res, handled, err := handleNonSendOutcome(ctx, tx, job, deliveryID, outcome, hadUncertain, effectiveUncertain); handled {
		return res, err
	}

	outbound := outcome.outbound
	var zeroHash [sha256.Size]byte
	if outbound.Send == nil || outbound.RequestSHA256 == zeroHash {
		return claimResult{}, jobs.ErrMailUnavailable
	}

	currentScope := w.Transport.DedupeScope()
	if hadUncertain {
		if err := verifyUncertainMailReplay(ctx, tx, deliveryID, job.ID, row.savedScope, row.savedHash, currentScope, outbound.RequestSHA256, effectiveUncertain); err != nil {
			return claimResult{}, err
		}
	}
	return w.claimMailAttemptTx(ctx, tx, job, deliveryID, outbound, currentScope, hadUncertain, effectiveUncertain)
}

func lockDeliveryForAttempt(ctx context.Context, tx pgx.Tx, deliveryID uuid.UUID) (lockedDelivery, error) {
	row := lockedDelivery{delivery: Delivery{ID: deliveryID.String()}}
	err := tx.QueryRow(ctx, `SELECT delivery_key, source_kind, source_id::text, template_name,
			template_version, send_by, status, dedupe_scope, request_sha256, first_attempted_at,
			last_attempted_at, uncertain_since, clock_timestamp()
		FROM app.mail_deliveries
		WHERE delivery_id = $1
		FOR UPDATE`, deliveryID).Scan(
		&row.delivery.DeliveryKey, &row.delivery.SourceKind, &row.delivery.SourceID, &row.delivery.TemplateName,
		&row.delivery.TemplateVersion, &row.delivery.SendBy, &row.status, &row.savedScope, &row.savedHash,
		&row.firstAttempted, &row.lastAttempted, &row.uncertainSince, &row.dbNow,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return lockedDelivery{}, river.JobCancel(jobs.ErrMailRejected)
	}
	if err != nil {
		return lockedDelivery{}, preSendError(ctx, err)
	}
	return row, nil
}

func handleTerminalDelivery(ctx context.Context, tx pgx.Tx, job *river.Job[mailenqueue.Args], status string) (claimResult, bool, error) {
	switch status {
	case "accepted", "cancelled":
		if err := completeAndCommit(ctx, tx, job); err != nil {
			return claimResult{}, true, preSendError(ctx, err)
		}
		return claimResult{done: true}, true, nil
	case "failed_permanent":
		return claimResult{}, true, river.JobCancel(jobs.ErrMailRejected)
	case "needs_reconciliation":
		return claimResult{}, true, river.JobCancel(jobs.ErrMailReconciliationRequired)
	default:
		return claimResult{}, false, nil
	}
}

func (w *Worker) checkAttemptDeadlines(ctx context.Context, tx pgx.Tx, job *river.Job[mailenqueue.Args], deliveryID uuid.UUID, row lockedDelivery, hadUncertain bool, effectiveUncertain time.Time) (claimResult, bool, error) {
	if !row.dbNow.Before(row.delivery.SendBy) {
		return finishExpiredDelivery(ctx, tx, job, deliveryID, hadUncertain, effectiveUncertain)
	}
	if hadUncertain {
		window := w.Transport.IdempotencyWindow()
		if window <= 0 || row.dbNow.Sub(effectiveUncertain) >= window {
			if err := markNeedsReconciliation(ctx, tx, deliveryID, job.ID, effectiveUncertain, jobs.ErrMailReconciliationRequired); err != nil {
				return claimResult{}, true, preSendError(ctx, err)
			}
			return claimResult{}, true, river.JobCancel(jobs.ErrMailReconciliationRequired)
		}
	}
	return claimResult{}, false, nil
}

func finishExpiredDelivery(ctx context.Context, tx pgx.Tx, job *river.Job[mailenqueue.Args], deliveryID uuid.UUID, hadUncertain bool, effectiveUncertain time.Time) (claimResult, bool, error) {
	if !hadUncertain {
		if err := cancelAndComplete(ctx, tx, job, deliveryID, "expired"); err != nil {
			return claimResult{}, true, preSendError(ctx, err)
		}
		return claimResult{done: true}, true, nil
	}
	if err := markNeedsReconciliation(ctx, tx, deliveryID, job.ID, effectiveUncertain, jobs.ErrMailReconciliationRequired); err != nil {
		return claimResult{}, true, preSendError(ctx, err)
	}
	return claimResult{}, true, river.JobCancel(jobs.ErrMailReconciliationRequired)
}

func (w *Worker) resolvePreparedOutcome(ctx context.Context, tx pgx.Tx, d Delivery, outcome preparedOutcome) (preparedOutcome, error) {
	if w.PrepareTx != nil {
		prepCtx, cancel := context.WithTimeout(ctx, w.prepareTimeout())
		prepared, err := w.PrepareTx(prepCtx, tx, d)
		cancel()
		outcome = w.prepareOutbound(d, prepared, err)
		if outcome.abortErr != nil {
			return preparedOutcome{}, preSendError(ctx, outcome.abortErr)
		}
	}
	if outcome.skipped {
		return preparedOutcome{}, jobs.ErrMailUnavailable
	}
	return outcome, nil
}

func handleNonSendOutcome(ctx context.Context, tx pgx.Tx, job *river.Job[mailenqueue.Args], deliveryID uuid.UUID, outcome preparedOutcome, hadUncertain bool, effectiveUncertain time.Time) (claimResult, bool, error) {
	if outcome.renderFailed {
		var err error
		if hadUncertain {
			err = markNeedsReconciliation(ctx, tx, deliveryID, job.ID, effectiveUncertain, jobs.ErrMailRenderFailed)
		} else {
			err = markPermanentFailure(ctx, tx, deliveryID, job.ID, jobs.ErrMailRenderFailed)
		}
		if err != nil {
			return claimResult{}, true, preSendError(ctx, err)
		}
		return claimResult{}, true, river.JobCancel(jobs.ErrMailRenderFailed)
	}
	if outcome.retryErr != nil {
		var uncertainArg *time.Time
		if hadUncertain {
			uncertainArg = &effectiveUncertain
		}
		if err := markPrepareRetry(ctx, tx, deliveryID, job.ID, hadUncertain, uncertainArg, outcome.retryErr); err != nil {
			return claimResult{}, true, preSendError(ctx, err)
		}
		return claimResult{}, true, outcome.retryErr
	}
	if outcome.cancelReason == "" {
		return claimResult{}, false, nil
	}
	if !hadUncertain {
		if err := cancelAndComplete(ctx, tx, job, deliveryID, outcome.cancelReason); err != nil {
			return claimResult{}, true, preSendError(ctx, err)
		}
		return claimResult{done: true}, true, nil
	}
	if err := markNeedsReconciliation(ctx, tx, deliveryID, job.ID, effectiveUncertain, jobs.ErrMailRevokedAfterUncertain); err != nil {
		return claimResult{}, true, preSendError(ctx, err)
	}
	return claimResult{}, true, river.JobCancel(jobs.ErrMailRevokedAfterUncertain)
}

func verifyUncertainMailReplay(ctx context.Context, tx pgx.Tx, deliveryID uuid.UUID, jobID int64, savedScope *string, savedHash []byte, currentScope string, requestHash [sha256.Size]byte, effectiveUncertain time.Time) error {
	if savedScope == nil || *savedScope == "" || currentScope == "" || *savedScope != currentScope {
		if err := markNeedsReconciliation(ctx, tx, deliveryID, jobID, effectiveUncertain, jobs.ErrMailReconciliationRequired); err != nil {
			return preSendError(ctx, err)
		}
		return river.JobCancel(jobs.ErrMailReconciliationRequired)
	}
	if len(savedHash) != sha256.Size || !bytes.Equal(savedHash, requestHash[:]) {
		if err := markNeedsReconciliation(ctx, tx, deliveryID, jobID, effectiveUncertain, jobs.ErrMailConflict); err != nil {
			return preSendError(ctx, err)
		}
		return river.JobCancel(jobs.ErrMailConflict)
	}
	return nil
}

func (w *Worker) claimMailAttemptTx(ctx context.Context, tx pgx.Tx, job *river.Job[mailenqueue.Args], deliveryID uuid.UUID, outbound Outbound, currentScope string, hadUncertain bool, effectiveUncertain time.Time) (claimResult, error) {
	attemptID, err := uuid.NewV7()
	if err != nil {
		return claimResult{}, err
	}
	var uncertainArg *time.Time
	var windowDeadline *time.Time
	if hadUncertain {
		uncertainArg = &effectiveUncertain
		deadline := effectiveUncertain.Add(w.Transport.IdempotencyWindow())
		windowDeadline = &deadline
	}
	var scopeArg *string
	if currentScope != "" {
		scopeArg = &currentScope
	}
	tag, err := tx.Exec(ctx, `WITH decision AS (SELECT clock_timestamp() AS now)
		UPDATE app.mail_deliveries d
		SET status = 'dispatching',
			dedupe_scope = CASE WHEN $6 THEN d.dedupe_scope ELSE $7::text END,
			request_sha256 = CASE WHEN $6 THEN d.request_sha256 ELSE $2 END,
			active_attempt_id = $3,
			attempt_count = d.attempt_count + 1,
			first_attempted_at = COALESCE(d.first_attempted_at, decision.now),
			last_attempted_at = decision.now,
			uncertain_since = COALESCE(d.uncertain_since, $4::timestamptz),
			river_job_id = $5
		FROM decision
		WHERE d.delivery_id = $1
			AND decision.now < d.send_by
			AND (NOT $6 OR decision.now < $8::timestamptz)`,
		deliveryID, outbound.RequestSHA256[:], attemptID, uncertainArg, job.ID, hadUncertain, scopeArg, windowDeadline)
	if err != nil {
		return claimResult{}, preSendError(ctx, err)
	}
	if tag.RowsAffected() == 0 {
		res, _, err := finishExpiredDelivery(ctx, tx, job, deliveryID, hadUncertain, effectiveUncertain)
		return res, err
	}
	if err := postgres.Commit(ctx, tx); err != nil {
		return claimResult{}, preSendError(ctx, err)
	}
	return claimResult{attemptID: attemptID, send: outbound.Send}, nil
}

func (w *Worker) finishAttempt(ctx context.Context, job *river.Job[mailenqueue.Args], deliveryID, attemptID uuid.UUID, res SendResult, sendErr error) error {
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()

	tx, err := w.Pool.BeginTx(persistCtx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return jobs.ErrMailUnconfirmed
	}
	defer func() { _ = postgres.Rollback(persistCtx, tx) }()

	var hadUncertain bool
	err = tx.QueryRow(persistCtx, `SELECT uncertain_since IS NOT NULL FROM app.mail_deliveries
		WHERE delivery_id = $1 AND active_attempt_id = $2 FOR UPDATE`,
		deliveryID, attemptID).Scan(&hadUncertain)
	if err != nil {
		return jobs.ErrMailUnconfirmed
	}

	if sendErr == nil && (res.ProviderName == "" || res.ProviderMessageID == "") {
		sendErr = &SendError{Kind: OutcomeInvalidReply, Code: jobs.ErrMailInvalidReply}
	}
	if sendErr == nil {
		return w.finishAcceptedAttempt(ctx, persistCtx, tx, job, deliveryID, attemptID, res)
	}
	return w.finishFailedAttempt(persistCtx, tx, deliveryID, attemptID, hadUncertain, sendErr)
}

func (w *Worker) finishAcceptedAttempt(ctx, persistCtx context.Context, tx pgx.Tx, job *river.Job[mailenqueue.Args], deliveryID, attemptID uuid.UUID, res SendResult) error {
	tag, err := tx.Exec(persistCtx, `UPDATE app.mail_deliveries
		SET status = 'accepted',
			active_attempt_id = NULL,
			provider_name = $2,
			provider_message_id = $3,
			provider_replayed = $4,
			last_error_code = NULL,
			accepted_at = clock_timestamp(),
			finalized_at = clock_timestamp()
		WHERE delivery_id = $1 AND active_attempt_id = $5`,
		deliveryID, res.ProviderName, res.ProviderMessageID, res.Replayed, attemptID)
	if err != nil || tag.RowsAffected() != 1 {
		return jobs.ErrMailUnconfirmed
	}
	done, err := river.JobCompleteTx[*riverpgxv5.Driver](persistCtx, tx, job)
	if err != nil || done.State != rivertype.JobStateCompleted {
		return jobs.ErrMailUnconfirmed
	}
	if err := postgres.Commit(persistCtx, tx); err != nil {
		if errors.Is(err, postgres.ErrCommitUnknown) && w.confirmAccepted(ctx, job.ID, deliveryID) {
			return nil
		}
		return jobs.ErrMailUnconfirmed
	}
	return nil
}

func (w *Worker) finishFailedAttempt(persistCtx context.Context, tx pgx.Tx, deliveryID, attemptID uuid.UUID, hadUncertain bool, sendErr error) error {
	kind, code := classifySendError(sendErr)
	switch kind {
	case OutcomeRejectedPermanent:
		status := "failed_permanent"
		finalCode := code
		if hadUncertain {
			status = "needs_reconciliation"
			finalCode = jobs.ErrMailReconciliationRequired
		}
		return commitDeliveryUpdate(persistCtx, tx, `UPDATE app.mail_deliveries
			SET status = $2,
				active_attempt_id = NULL,
				last_error_code = $3,
				finalized_at = clock_timestamp()
			WHERE delivery_id = $1 AND active_attempt_id = $4`,
			river.JobCancel(finalCode), deliveryID, status, finalCode.Error(), attemptID)
	case OutcomeConflict:
		return commitDeliveryUpdate(persistCtx, tx, `UPDATE app.mail_deliveries
			SET status = 'needs_reconciliation',
				active_attempt_id = NULL,
				uncertain_since = COALESCE(uncertain_since, last_attempted_at, clock_timestamp()),
				last_error_code = $2,
				finalized_at = clock_timestamp()
			WHERE delivery_id = $1 AND active_attempt_id = $3`,
			river.JobCancel(code), deliveryID, code.Error(), attemptID)
	case OutcomeRetryableConfig, OutcomeRateLimited, OutcomeUnavailable:
		return commitDeliveryUpdate(persistCtx, tx, `UPDATE app.mail_deliveries
			SET status = CASE WHEN uncertain_since IS NOT NULL THEN 'uncertain' ELSE 'retryable' END,
				active_attempt_id = NULL,
				last_error_code = $2
			WHERE delivery_id = $1 AND active_attempt_id = $3`,
			code, deliveryID, code.Error(), attemptID)
	default:
		if w.Transport.IdempotencyWindow() <= 0 {
			return commitDeliveryUpdate(persistCtx, tx, `UPDATE app.mail_deliveries
				SET status = 'needs_reconciliation',
					active_attempt_id = NULL,
					uncertain_since = COALESCE(uncertain_since, last_attempted_at, clock_timestamp()),
					last_error_code = $2,
					finalized_at = clock_timestamp()
				WHERE delivery_id = $1 AND active_attempt_id = $3`,
				river.JobCancel(jobs.ErrMailReconciliationRequired), deliveryID, jobs.ErrMailReconciliationRequired.Error(), attemptID)
		}
		return commitDeliveryUpdate(persistCtx, tx, `UPDATE app.mail_deliveries
			SET status = 'uncertain',
				active_attempt_id = NULL,
				uncertain_since = COALESCE(uncertain_since, last_attempted_at, clock_timestamp()),
				last_error_code = $2
			WHERE delivery_id = $1 AND active_attempt_id = $3`,
			code, deliveryID, code.Error(), attemptID)
	}
}

func commitDeliveryUpdate(persistCtx context.Context, tx pgx.Tx, query string, resultErr error, args ...any) error {
	if _, err := tx.Exec(persistCtx, query, args...); err != nil {
		return jobs.ErrMailUnconfirmed
	}
	if err := postgres.Commit(persistCtx, tx); err != nil {
		return jobs.ErrMailUnconfirmed
	}
	return resultErr
}

func (w *Worker) confirmAccepted(ctx context.Context, jobID int64, deliveryID uuid.UUID) bool {
	confirm, cancel := context.WithTimeout(context.WithoutCancel(ctx), 250*time.Millisecond)
	defer cancel()
	var ok bool
	err := w.Pool.QueryRow(confirm, `SELECT EXISTS (
		SELECT FROM app.river_job j, app.mail_deliveries d
		WHERE j.id = $1 AND j.state = 'completed'
			AND d.delivery_id = $2 AND d.status = 'accepted'
	)`, jobID, deliveryID).Scan(&ok)
	return err == nil && ok
}

func classifySendError(err error) (OutcomeKind, error) {
	if se, ok := errors.AsType[*SendError](err); ok && se != nil && se.Code != nil {
		return se.Kind, se.Code
	}
	return OutcomeUnconfirmed, jobs.ErrMailUnconfirmed
}

func preSendError(ctx context.Context, err error) error {
	if errors.Is(err, context.Canceled) && ctx.Err() == context.Canceled {
		return context.Canceled
	}
	return err
}

func completeAndCommit(ctx context.Context, tx pgx.Tx, job *river.Job[mailenqueue.Args]) error {
	done, err := river.JobCompleteTx[*riverpgxv5.Driver](ctx, tx, job)
	if err != nil {
		return err
	}
	if done.State != rivertype.JobStateCompleted {
		return errors.New("mail job completion rejected")
	}
	return postgres.Commit(ctx, tx)
}

func cancelAndComplete(ctx context.Context, tx pgx.Tx, job *river.Job[mailenqueue.Args], deliveryID uuid.UUID, reason string) error {
	_, err := tx.Exec(ctx, `UPDATE app.mail_deliveries
		SET status = 'cancelled',
			active_attempt_id = NULL,
			cancel_reason = $2,
			last_error_code = NULL,
			river_job_id = $3,
			finalized_at = clock_timestamp()
		WHERE delivery_id = $1`, deliveryID, reason, job.ID)
	if err != nil {
		return err
	}
	return completeAndCommit(ctx, tx, job)
}

func markNeedsReconciliation(ctx context.Context, tx pgx.Tx, deliveryID uuid.UUID, jobID int64, uncertainSince time.Time, code error) error {
	_, err := tx.Exec(ctx, `UPDATE app.mail_deliveries
		SET status = 'needs_reconciliation',
			active_attempt_id = NULL,
			uncertain_since = COALESCE(uncertain_since, $2),
			last_error_code = $3,
			river_job_id = $4,
			finalized_at = clock_timestamp()
		WHERE delivery_id = $1`, deliveryID, uncertainSince, code.Error(), jobID)
	if err != nil {
		return err
	}
	return postgres.Commit(ctx, tx)
}

func markPermanentFailure(ctx context.Context, tx pgx.Tx, deliveryID uuid.UUID, jobID int64, code error) error {
	_, err := tx.Exec(ctx, `UPDATE app.mail_deliveries
		SET status = 'failed_permanent',
			active_attempt_id = NULL,
			last_error_code = $2,
			river_job_id = $3,
			finalized_at = clock_timestamp()
		WHERE delivery_id = $1`, deliveryID, code.Error(), jobID)
	if err != nil {
		return err
	}
	return postgres.Commit(ctx, tx)
}

func safePrepareRetryError(err error) error {
	switch {
	case errors.Is(err, jobs.ErrMailRecipientMissing):
		return jobs.ErrMailRecipientMissing
	case errors.Is(err, jobs.ErrMailSourceUnavailable):
		return jobs.ErrMailSourceUnavailable
	default:
		return jobs.ErrMailUnavailable
	}
}

func markPrepareRetry(ctx context.Context, tx pgx.Tx, deliveryID uuid.UUID, jobID int64, hadUncertain bool, uncertainSince *time.Time, code error) error {
	_, err := tx.Exec(ctx, `UPDATE app.mail_deliveries
		SET status = CASE WHEN $5 THEN 'uncertain' ELSE 'retryable' END,
			active_attempt_id = NULL,
			uncertain_since = COALESCE(uncertain_since, $2::timestamptz),
			last_error_code = $3,
			river_job_id = $4
		WHERE delivery_id = $1`, deliveryID, uncertainSince, code.Error(), jobID, hadUncertain)
	if err != nil {
		return err
	}
	return postgres.Commit(ctx, tx)
}

func BuildRequest(d Delivery, p Prepared) (ProviderRequest, error) {
	if !validBareEmail(p.To) {
		return ProviderRequest{}, mailtemplate.ErrInvalid
	}
	if p.ReplyTo != "" && !validBareEmail(p.ReplyTo) {
		return ProviderRequest{}, mailtemplate.ErrInvalid
	}
	subject := strings.TrimSpace(p.Subject)
	text := strings.TrimSpace(p.Text)
	html := strings.TrimSpace(p.HTML)
	if subject == "" || len(subject) > mailtemplate.MaxSubjectBytes ||
		strings.ContainsAny(subject, "\r\n\x00") || !utf8.ValidString(subject) ||
		text == "" || html == "" || !utf8.ValidString(text) || !utf8.ValidString(html) ||
		len(text)+len(html) > mailtemplate.MaxBodyBytes {
		return ProviderRequest{}, mailtemplate.ErrInvalid
	}
	return ProviderRequest{
		IdempotencyKey: d.ID,
		To:             p.To,
		Subject:        subject,
		Text:           text,
		HTML:           html,
		ReplyTo:        p.ReplyTo,
		ReferenceID:    d.ID,
		TemplateTag:    fmt.Sprintf("%s_v%d", d.TemplateName, d.TemplateVersion),
	}, nil
}

func validBareEmail(addr string) bool {
	if addr == "" || strings.ContainsAny(addr, "\r\n\x00") {
		return false
	}
	parsed, err := mail.ParseAddress(addr)
	return err == nil && parsed.Name == "" && parsed.Address == addr
}

func startAttempt(ctx context.Context, rawMetadata []byte, retry bool) (context.Context, trace.Span) {
	tracer := otel.Tracer("mail")
	if active := trace.SpanContextFromContext(ctx); active.IsValid() && !active.IsRemote() {
		return tracer.Start(ctx, "mail.send") //nolint:spancheck // caller ends returned span
	}
	var meta struct {
		Traceparent string `json:"traceparent"`
	}
	_ = json.Unmarshal(rawMetadata, &meta)
	remote := correlation.ParseTraceparent(meta.Traceparent)
	if !remote.IsValid() {
		return tracer.Start(ctx, "mail.send", trace.WithNewRoot()) //nolint:spancheck // caller ends returned span
	}
	if !retry {
		return tracer.Start(trace.ContextWithRemoteSpanContext(ctx, remote), "mail.send") //nolint:spancheck // caller ends returned span
	}
	return tracer.Start(ctx, "mail.send", trace.WithNewRoot(), trace.WithLinks(trace.Link{SpanContext: remote})) //nolint:spancheck // caller ends returned span
}
