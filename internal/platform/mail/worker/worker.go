package mailworker

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"fmt"
	"strings"
	"time"
	"uuid"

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
	"example.com/backend/internal/platform/runtime/strict"
)

const (
	defaultPrepareTimeout = 1500 * time.Millisecond
	MaxPrepareTimeout     = 3 * time.Second
	defaultSendTimeout    = 5 * time.Second
	maxSendTimeout        = 7 * time.Second
	maxWorkTimeout        = 8500 * time.Millisecond
	maxDedupeScopeBytes   = 512
	DefaultSoftStop       = 6 * time.Second
	DefaultDrain          = 8 * time.Second
	DefaultShutdown       = 10 * time.Second
)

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
	ID              string    `db:"-"`
	DeliveryKey     string    `db:"delivery_key"`
	SourceKind      string    `db:"source_kind"`
	SourceID        string    `db:"source_id"`
	TemplateName    string    `db:"template_name"`
	TemplateVersion int64     `db:"template_version"`
	SendBy          time.Time `db:"send_by"`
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
		err = ErrUnavailable
	}
	return Prepared{RetryErr: err}
}

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if pool == nil {
		return jobs.ErrAccess
	}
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
	return cmp.Or(w.PrepareTimeout, defaultPrepareTimeout)
}

func (w *Worker) sendTimeout() time.Duration {
	return cmp.Or(w.SendTimeout, defaultSendTimeout)
}

func ValidateTimeouts(prepare, send time.Duration) error {
	if prepare < 0 || prepare > MaxPrepareTimeout {
		return jobs.ErrRegistry
	}
	if send < 0 || send > maxSendTimeout {
		return jobs.ErrRegistry
	}
	prepare = cmp.Or(prepare, defaultPrepareTimeout)
	send = cmp.Or(send, defaultSendTimeout)
	if prepare+send > maxWorkTimeout {
		return jobs.ErrRegistry
	}
	return nil
}

func (w *Worker) ValidateWorker() error {
	if w == nil || w.Pool == nil || w.Transport == nil || (w.Prepare == nil) == (w.PrepareTx == nil) {
		return jobs.ErrRegistry
	}
	if err := ValidateTimeouts(w.PrepareTimeout, w.SendTimeout); err != nil {
		return err
	}
	if w.Transport.IdempotencyWindow() < 0 {
		return jobs.ErrRegistry
	}
	scope := w.Transport.DedupeScope()
	if !strict.CleanOptionalTrimmed(scope, maxDedupeScopeBytes) {
		return jobs.ErrRegistry
	}
	if w.Transport.IdempotencyWindow() > 0 && scope == "" {
		return jobs.ErrRegistry
	}
	return nil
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

type prepareKind uint8

const (
	prepareReady prepareKind = iota + 1
	prepareSkipped
	prepareRenderFailed
	prepareRetry
	prepareCancel
)

type preparedOutcome struct {
	kind         prepareKind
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
	deliveryID, ok := strict.ParseUUID(job.Args.DeliveryID)
	if !ok || job.Queue != mailenqueue.Queue {
		return river.JobCancel(ErrRejected)
	}
	var outcome preparedOutcome
	if w.Prepare != nil {
		pre, err := w.preflight(ctx, deliveryID)
		if err != nil {
			return err
		}
		if pre.skipPrepare {
			outcome = preparedOutcome{kind: prepareSkipped}
		} else {
			prepCtx, cancelPrep := context.WithTimeout(ctx, w.prepareTimeout())
			prepared, err := w.Prepare(prepCtx, pre.delivery)
			cancelPrep()
			outcome, err = w.prepareOutbound(pre.delivery, prepared, err)
			if err != nil {
				return preSendError(ctx, err)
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

type preflightRow struct {
	Delivery
	Status         string     `db:"status"`
	FirstAttempted *time.Time `db:"first_attempted_at"`
	LastAttempted  *time.Time `db:"last_attempted_at"`
	UncertainSince *time.Time `db:"uncertain_since"`
	DBNow          time.Time  `db:"db_now"`
}

func (w *Worker) preflight(ctx context.Context, deliveryID uuid.UUID) (preflightResult, error) {
	rows, err := w.Pool.Query(ctx, `SELECT delivery_key, source_kind, source_id::text, template_name,
			template_version, send_by, status, first_attempted_at,
			last_attempted_at, uncertain_since, clock_timestamp() AS db_now
		FROM app.mail_deliveries
		WHERE delivery_id = $1`, deliveryID)
	if err != nil {
		return preflightResult{}, preSendError(ctx, err)
	}
	row, err := pgx.CollectOneRow(rows, pgx.RowToStructByName[preflightRow])
	if errors.Is(err, pgx.ErrNoRows) {
		return preflightResult{}, river.JobCancel(ErrRejected)
	}
	if err != nil {
		return preflightResult{}, preSendError(ctx, err)
	}
	row.ID = deliveryID.String()
	switch row.Status {
	case "accepted", "cancelled":
		return preflightResult{delivery: row.Delivery, skipPrepare: true}, nil
	case "failed_permanent":
		return preflightResult{}, river.JobCancel(ErrRejected)
	case "needs_reconciliation":
		return preflightResult{}, river.JobCancel(ErrReconciliationRequired)
	}
	effectiveUncertain, hadUncertain := uncertainState(row.Status, row.FirstAttempted, row.LastAttempted, row.UncertainSince, row.DBNow)
	if !row.DBNow.Before(row.SendBy) {
		return preflightResult{delivery: row.Delivery, skipPrepare: true}, nil
	}
	if hadUncertain {
		window := w.Transport.IdempotencyWindow()
		if window <= 0 || row.DBNow.Sub(effectiveUncertain) >= window {
			return preflightResult{delivery: row.Delivery, skipPrepare: true}, nil
		}
	}
	return preflightResult{delivery: row.Delivery}, nil
}

func uncertainState(status string, firstAttempted, lastAttempted, uncertainSince *time.Time, dbNow time.Time) (time.Time, bool) {
	if status != "uncertain" && status != "dispatching" && uncertainSince == nil {
		return time.Time{}, false
	}
	if ts := cmp.Or(uncertainSince, lastAttempted, firstAttempted); ts != nil {
		return *ts, true
	}
	return dbNow, true
}

func (w *Worker) prepareOutbound(d Delivery, prepared Prepared, err error) (preparedOutcome, error) {
	if err != nil {
		if errors.Is(err, mailtemplate.ErrUnknown) || errors.Is(err, mailtemplate.ErrInvalid) {
			return preparedOutcome{kind: prepareRenderFailed}, nil
		}
		return preparedOutcome{}, err
	}
	return w.buildPreparedOutbound(d, prepared), nil
}

func (w *Worker) buildPreparedOutbound(d Delivery, prepared Prepared) preparedOutcome {
	if prepared.RetryErr != nil {
		return preparedOutcome{kind: prepareRetry, retryErr: safePrepareRetryError(prepared.RetryErr)}
	}
	if !prepared.Eligible {
		return preparedOutcome{kind: prepareCancel, cancelReason: cmp.Or(strings.TrimSpace(prepared.CancelReason), "ineligible")}
	}
	req, err := BuildRequest(d, prepared)
	if err != nil {
		return preparedOutcome{kind: prepareRenderFailed}
	}
	outbound, err := w.Transport.Prepare(req)
	var zeroHash [sha256.Size]byte
	if err != nil || outbound.Send == nil || outbound.RequestSHA256 == zeroHash {
		return preparedOutcome{kind: prepareRenderFailed}
	}
	return preparedOutcome{kind: prepareReady, outbound: outbound}
}

type lockedDelivery struct {
	Delivery
	Status         string     `db:"status"`
	SavedScope     string     `db:"dedupe_scope"`
	SavedHash      []byte     `db:"request_sha256"`
	FirstAttempted *time.Time `db:"first_attempted_at"`
	LastAttempted  *time.Time `db:"last_attempted_at"`
	UncertainSince *time.Time `db:"uncertain_since"`
	DBNow          time.Time  `db:"db_now"`
}

type attemptTx struct {
	w           *Worker
	tx          pgx.Tx
	job         *river.Job[mailenqueue.Args]
	deliveryID  uuid.UUID
	row         lockedDelivery
	uncertainAt *time.Time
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
	a := attemptTx{
		w:          w,
		tx:         tx,
		job:        job,
		deliveryID: deliveryID,
		row:        row,
	}
	if res, handled, err := a.handleTerminalDelivery(ctx); handled {
		return res, err
	}
	if effectiveUncertain, ok := uncertainState(row.Status, row.FirstAttempted, row.LastAttempted, row.UncertainSince, row.DBNow); ok {
		a.uncertainAt = new(effectiveUncertain)
	}
	if res, handled, err := a.checkAttemptDeadlines(ctx); handled {
		return res, err
	}

	outcome, err = a.resolvePreparedOutcome(ctx, outcome)
	if err != nil {
		return claimResult{}, err
	}
	if res, handled, err := a.handleNonSendOutcome(ctx, outcome); handled {
		return res, err
	}

	outbound := outcome.outbound
	var zeroHash [sha256.Size]byte
	if outbound.Send == nil || outbound.RequestSHA256 == zeroHash {
		return claimResult{}, ErrUnavailable
	}

	currentScope := w.Transport.DedupeScope()
	if a.uncertainAt != nil {
		if err := a.verifyUncertainMailReplay(ctx, currentScope, outbound.RequestSHA256); err != nil {
			return claimResult{}, err
		}
	}
	return a.claimMailAttemptTx(ctx, outbound, currentScope)
}

func lockDeliveryForAttempt(ctx context.Context, tx pgx.Tx, deliveryID uuid.UUID) (lockedDelivery, error) {
	rows, err := tx.Query(ctx, `SELECT delivery_key, source_kind, source_id::text, template_name,
			template_version, send_by, status, COALESCE(dedupe_scope, '') AS dedupe_scope, request_sha256, first_attempted_at,
			last_attempted_at, uncertain_since, clock_timestamp() AS db_now
		FROM app.mail_deliveries
		WHERE delivery_id = $1
		FOR UPDATE`, deliveryID)
	if err != nil {
		return lockedDelivery{}, preSendError(ctx, err)
	}
	row, err := pgx.CollectOneRow(rows, pgx.RowToStructByName[lockedDelivery])
	if errors.Is(err, pgx.ErrNoRows) {
		return lockedDelivery{}, river.JobCancel(ErrRejected)
	}
	if err != nil {
		return lockedDelivery{}, preSendError(ctx, err)
	}
	row.ID = deliveryID.String()
	return row, nil
}

func (a *attemptTx) handleTerminalDelivery(ctx context.Context) (claimResult, bool, error) {
	switch a.row.Status {
	case "accepted", "cancelled":
		if err := a.completeAndCommit(ctx); err != nil {
			return claimResult{}, true, preSendError(ctx, err)
		}
		return claimResult{done: true}, true, nil
	case "failed_permanent":
		return claimResult{}, true, river.JobCancel(ErrRejected)
	case "needs_reconciliation":
		return claimResult{}, true, river.JobCancel(ErrReconciliationRequired)
	default:
		return claimResult{}, false, nil
	}
}

func (a *attemptTx) checkAttemptDeadlines(ctx context.Context) (claimResult, bool, error) {
	if !a.row.DBNow.Before(a.row.SendBy) {
		return a.finishExpiredDelivery(ctx)
	}
	if a.uncertainAt != nil {
		window := a.w.Transport.IdempotencyWindow()
		if window <= 0 || a.row.DBNow.Sub(*a.uncertainAt) >= window {
			if err := a.markNeedsReconciliation(ctx, ErrReconciliationRequired); err != nil {
				return claimResult{}, true, preSendError(ctx, err)
			}
			return claimResult{}, true, river.JobCancel(ErrReconciliationRequired)
		}
	}
	return claimResult{}, false, nil
}

func (a *attemptTx) finishExpiredDelivery(ctx context.Context) (claimResult, bool, error) {
	if a.uncertainAt == nil {
		if err := a.cancelAndComplete(ctx, "expired"); err != nil {
			return claimResult{}, true, preSendError(ctx, err)
		}
		return claimResult{done: true}, true, nil
	}
	if err := a.markNeedsReconciliation(ctx, ErrReconciliationRequired); err != nil {
		return claimResult{}, true, preSendError(ctx, err)
	}
	return claimResult{}, true, river.JobCancel(ErrReconciliationRequired)
}

func (a *attemptTx) resolvePreparedOutcome(ctx context.Context, outcome preparedOutcome) (preparedOutcome, error) {
	if a.w.PrepareTx != nil {
		prepCtx, cancel := context.WithTimeout(ctx, a.w.prepareTimeout())
		prepared, err := a.w.PrepareTx(prepCtx, a.tx, a.row.Delivery)
		cancel()
		var prepErr error
		outcome, prepErr = a.w.prepareOutbound(a.row.Delivery, prepared, err)
		if prepErr != nil {
			return preparedOutcome{}, preSendError(ctx, prepErr)
		}
	}
	if outcome.kind == prepareSkipped {
		return preparedOutcome{}, ErrUnavailable
	}
	return outcome, nil
}

func (a *attemptTx) handleNonSendOutcome(ctx context.Context, outcome preparedOutcome) (claimResult, bool, error) {
	switch outcome.kind {
	case prepareReady:
		return claimResult{}, false, nil
	case prepareRenderFailed:
		var err error
		if a.uncertainAt != nil {
			err = a.markNeedsReconciliation(ctx, ErrRenderFailed)
		} else {
			err = a.markPermanentFailure(ctx, ErrRenderFailed)
		}
		if err != nil {
			return claimResult{}, true, preSendError(ctx, err)
		}
		return claimResult{}, true, river.JobCancel(ErrRenderFailed)
	case prepareRetry:
		if err := a.markPrepareRetry(ctx, outcome.retryErr); err != nil {
			return claimResult{}, true, preSendError(ctx, err)
		}
		return claimResult{}, true, outcome.retryErr
	case prepareCancel:
		if a.uncertainAt == nil {
			if err := a.cancelAndComplete(ctx, outcome.cancelReason); err != nil {
				return claimResult{}, true, preSendError(ctx, err)
			}
			return claimResult{done: true}, true, nil
		}
		if err := a.markNeedsReconciliation(ctx, ErrRevokedAfterUncertain); err != nil {
			return claimResult{}, true, preSendError(ctx, err)
		}
		return claimResult{}, true, river.JobCancel(ErrRevokedAfterUncertain)
	default:
		return claimResult{}, true, ErrUnavailable
	}
}

func (a *attemptTx) verifyUncertainMailReplay(ctx context.Context, currentScope string, requestHash [sha256.Size]byte) error {
	if a.row.SavedScope == "" || currentScope == "" || a.row.SavedScope != currentScope {
		if err := a.markNeedsReconciliation(ctx, ErrReconciliationRequired); err != nil {
			return preSendError(ctx, err)
		}
		return river.JobCancel(ErrReconciliationRequired)
	}
	if len(a.row.SavedHash) != sha256.Size || !bytes.Equal(a.row.SavedHash, requestHash[:]) {
		if err := a.markNeedsReconciliation(ctx, ErrConflict); err != nil {
			return preSendError(ctx, err)
		}
		return river.JobCancel(ErrConflict)
	}
	return nil
}

func (a *attemptTx) claimMailAttemptTx(ctx context.Context, outbound Outbound, currentScope string) (claimResult, error) {
	attemptID := uuid.NewV7()
	var windowDeadline *time.Time
	if a.uncertainAt != nil {
		windowDeadline = new(a.uncertainAt.Add(a.w.Transport.IdempotencyWindow()))
	}
	tag, err := a.tx.Exec(ctx, `WITH decision AS (SELECT clock_timestamp() AS now)
		UPDATE app.mail_deliveries d
		SET status = 'dispatching',
			dedupe_scope = CASE WHEN $4::timestamptz IS NOT NULL THEN d.dedupe_scope ELSE NULLIF($6::text, '') END,
			request_sha256 = CASE WHEN $4::timestamptz IS NOT NULL THEN d.request_sha256 ELSE $2 END,
			active_attempt_id = $3,
			attempt_count = d.attempt_count + 1,
			first_attempted_at = COALESCE(d.first_attempted_at, decision.now),
			last_attempted_at = decision.now,
			uncertain_since = COALESCE(d.uncertain_since, $4::timestamptz),
			river_job_id = $5
		FROM decision
		WHERE d.delivery_id = $1
			AND decision.now < d.send_by
			AND ($4::timestamptz IS NULL OR decision.now < $7::timestamptz)`,
		a.deliveryID, outbound.RequestSHA256[:], attemptID, a.uncertainAt, a.job.ID, currentScope, windowDeadline)
	if err != nil {
		return claimResult{}, preSendError(ctx, err)
	}
	if tag.RowsAffected() == 0 {
		res, _, err := a.finishExpiredDelivery(ctx)
		return res, err
	}
	if err := postgres.Commit(ctx, a.tx); err != nil {
		return claimResult{}, preSendError(ctx, err)
	}
	return claimResult{attemptID: attemptID, send: outbound.Send}, nil
}

func (w *Worker) finishAttempt(ctx context.Context, job *river.Job[mailenqueue.Args], deliveryID, attemptID uuid.UUID, res SendResult, sendErr error) error {
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()

	tx, err := w.Pool.BeginTx(persistCtx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return ErrUnconfirmed
	}
	defer func() { _ = postgres.Rollback(persistCtx, tx) }()

	var hadUncertain bool
	err = tx.QueryRow(persistCtx, `SELECT uncertain_since IS NOT NULL FROM app.mail_deliveries
		WHERE delivery_id = $1 AND active_attempt_id = $2 FOR UPDATE`,
		deliveryID, attemptID).Scan(&hadUncertain)
	if err != nil {
		return ErrUnconfirmed
	}

	if sendErr == nil && (res.ProviderName == "" || res.ProviderMessageID == "") {
		sendErr = &SendError{Kind: OutcomeInvalidReply}
	}
	if sendErr == nil {
		return w.finishAcceptedAttempt(persistCtx, tx, job, deliveryID, attemptID, res)
	}
	return w.finishFailedAttempt(persistCtx, tx, deliveryID, attemptID, hadUncertain, sendErr)
}

func (w *Worker) finishAcceptedAttempt(persistCtx context.Context, tx pgx.Tx, job *river.Job[mailenqueue.Args], deliveryID, attemptID uuid.UUID, res SendResult) error {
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
		return ErrUnconfirmed
	}
	done, err := river.JobCompleteTx[*riverpgxv5.Driver](persistCtx, tx, job)
	if err != nil || done.State != rivertype.JobStateCompleted {
		return ErrUnconfirmed
	}
	if err := postgres.Commit(persistCtx, tx); err != nil {
		if errors.Is(err, postgres.ErrCommitUnknown) && w.confirmAccepted(persistCtx, job.ID, deliveryID) {
			return nil
		}
		return ErrUnconfirmed
	}
	return nil
}

func (w *Worker) finishFailedAttempt(persistCtx context.Context, tx pgx.Tx, deliveryID, attemptID uuid.UUID, hadUncertain bool, sendErr error) error {
	failure, _ := errors.AsType[*SendError](sendErr)
	code := failure.reason()
	switch code {
	case ErrRejected:
		status := "failed_permanent"
		finalCode := code
		if hadUncertain {
			status = "needs_reconciliation"
			finalCode = ErrReconciliationRequired
		}
		return commitDeliveryUpdate(persistCtx, tx, `UPDATE app.mail_deliveries
			SET status = $2,
				active_attempt_id = NULL,
				last_error_code = $3,
				finalized_at = clock_timestamp()
			WHERE delivery_id = $1 AND active_attempt_id = $4`,
			river.JobCancel(finalCode), deliveryID, status, finalCode.Error(), attemptID)
	case ErrConflict:
		return markAttemptNeedsReconciliation(persistCtx, tx, deliveryID, attemptID, code)
	case ErrAuthOrDomain, ErrRateLimited, ErrUnavailable:
		return commitDeliveryUpdate(persistCtx, tx, `UPDATE app.mail_deliveries
			SET status = CASE WHEN uncertain_since IS NOT NULL THEN 'uncertain' ELSE 'retryable' END,
				active_attempt_id = NULL,
				last_error_code = $2
			WHERE delivery_id = $1 AND active_attempt_id = $3`,
			code, deliveryID, code.Error(), attemptID)
	default:
		if w.Transport.IdempotencyWindow() <= 0 {
			return markAttemptNeedsReconciliation(persistCtx, tx, deliveryID, attemptID, ErrReconciliationRequired)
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

func markAttemptNeedsReconciliation(persistCtx context.Context, tx pgx.Tx, deliveryID, attemptID uuid.UUID, code error) error {
	return commitDeliveryUpdate(persistCtx, tx, `UPDATE app.mail_deliveries
		SET status = 'needs_reconciliation',
			active_attempt_id = NULL,
			uncertain_since = COALESCE(uncertain_since, last_attempted_at, clock_timestamp()),
			last_error_code = $2,
			finalized_at = clock_timestamp()
		WHERE delivery_id = $1 AND active_attempt_id = $3`,
		river.JobCancel(code), deliveryID, code.Error(), attemptID)
}

func commitDeliveryUpdate(persistCtx context.Context, tx pgx.Tx, query string, resultErr error, args ...any) error {
	tag, err := tx.Exec(persistCtx, query, args...)
	if err != nil || tag.RowsAffected() != 1 {
		return ErrUnconfirmed
	}
	if err := postgres.Commit(persistCtx, tx); err != nil {
		return ErrUnconfirmed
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

func preSendError(ctx context.Context, err error) error {
	if errors.Is(err, context.Canceled) && ctx.Err() == context.Canceled {
		return context.Canceled
	}
	return err
}

func (a *attemptTx) completeAndCommit(ctx context.Context) error {
	done, err := river.JobCompleteTx[*riverpgxv5.Driver](ctx, a.tx, a.job)
	if err != nil {
		return err
	}
	if done.State != rivertype.JobStateCompleted {
		return errors.New("mail job completion rejected")
	}
	return postgres.Commit(ctx, a.tx)
}

func (a *attemptTx) cancelAndComplete(ctx context.Context, reason string) error {
	_, err := a.tx.Exec(ctx, `UPDATE app.mail_deliveries
		SET status = 'cancelled',
			active_attempt_id = NULL,
			cancel_reason = $2,
			last_error_code = NULL,
			river_job_id = $3,
			finalized_at = clock_timestamp()
		WHERE delivery_id = $1`, a.deliveryID, reason, a.job.ID)
	if err != nil {
		return err
	}
	return a.completeAndCommit(ctx)
}

func (a *attemptTx) markNeedsReconciliation(ctx context.Context, code error) error {
	uncertainSince := a.row.DBNow
	if a.uncertainAt != nil {
		uncertainSince = *a.uncertainAt
	}
	_, err := a.tx.Exec(ctx, `UPDATE app.mail_deliveries
		SET status = 'needs_reconciliation',
			active_attempt_id = NULL,
			uncertain_since = COALESCE(uncertain_since, $2),
			last_error_code = $3,
			river_job_id = $4,
			finalized_at = clock_timestamp()
		WHERE delivery_id = $1`, a.deliveryID, uncertainSince, code.Error(), a.job.ID)
	if err != nil {
		return err
	}
	return postgres.Commit(ctx, a.tx)
}

func (a *attemptTx) markPermanentFailure(ctx context.Context, code error) error {
	_, err := a.tx.Exec(ctx, `UPDATE app.mail_deliveries
		SET status = 'failed_permanent',
			active_attempt_id = NULL,
			last_error_code = $2,
			river_job_id = $3,
			finalized_at = clock_timestamp()
		WHERE delivery_id = $1`, a.deliveryID, code.Error(), a.job.ID)
	if err != nil {
		return err
	}
	return postgres.Commit(ctx, a.tx)
}

func safePrepareRetryError(err error) error {
	switch {
	case errors.Is(err, ErrRecipientMissing):
		return ErrRecipientMissing
	case errors.Is(err, ErrSourceUnavailable):
		return ErrSourceUnavailable
	default:
		return ErrUnavailable
	}
}

func (a *attemptTx) markPrepareRetry(ctx context.Context, code error) error {
	_, err := a.tx.Exec(ctx, `UPDATE app.mail_deliveries
		SET status = CASE WHEN $2::timestamptz IS NOT NULL THEN 'uncertain' ELSE 'retryable' END,
			active_attempt_id = NULL,
			uncertain_since = COALESCE(uncertain_since, $2::timestamptz),
			last_error_code = $3,
			river_job_id = $4
		WHERE delivery_id = $1`, a.deliveryID, a.uncertainAt, code.Error(), a.job.ID)
	if err != nil {
		return err
	}
	return postgres.Commit(ctx, a.tx)
}

func BuildRequest(d Delivery, p Prepared) (ProviderRequest, error) {
	if !strict.ValidBareEmail(p.To) {
		return ProviderRequest{}, mailtemplate.ErrInvalid
	}
	if p.ReplyTo != "" && !strict.ValidBareEmail(p.ReplyTo) {
		return ProviderRequest{}, mailtemplate.ErrInvalid
	}
	normalized, err := mailtemplate.Rendered{
		Subject: p.Subject,
		Text:    p.Text,
		HTML:    p.HTML,
	}.Normalize()
	if err != nil {
		return ProviderRequest{}, err
	}
	return ProviderRequest{
		IdempotencyKey: d.ID,
		To:             p.To,
		Subject:        normalized.Subject,
		Text:           normalized.Text,
		HTML:           normalized.HTML,
		ReplyTo:        p.ReplyTo,
		ReferenceID:    d.ID,
		TemplateTag:    fmt.Sprintf("%s_v%d", d.TemplateName, d.TemplateVersion),
	}, nil
}

func startAttempt(ctx context.Context, rawMetadata []byte, retry bool) (context.Context, trace.Span) {
	if active := trace.SpanContextFromContext(ctx); active.IsValid() && !active.IsRemote() {
		return otel.Tracer("mail").Start(ctx, "mail.send") //nolint:spancheck // caller ends returned span
	}
	var meta struct {
		Traceparent string `json:"traceparent"`
	}
	_ = json.Unmarshal(rawMetadata, &meta)
	return correlation.StartAttempt(ctx, correlation.Attempt{
		Scope:  "mail",
		Name:   "mail.send",
		Parent: meta.Traceparent,
		Retry:  retry,
	})
}
