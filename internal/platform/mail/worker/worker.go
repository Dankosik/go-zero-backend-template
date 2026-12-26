// Package mailworker executes transactional mail delivery jobs via a narrow Sender adapter.
package mailworker

import (
	"cmp"
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"

	jobs "example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/mail"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/mail/internal/reason"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/strict"
)

const (
	defaultPrepareTimeout = 1500 * time.Millisecond
	// MaxPrepareTimeout bounds source-data lookup before outbound delivery.
	MaxPrepareTimeout = 3 * time.Second
	maxWorkTimeout    = 8500 * time.Millisecond
	persistTimeout    = 1500 * time.Millisecond
	expiredReason     = "expired"
	// DefaultSoftStop is the recommended River soft-stop budget for mail workers.
	DefaultSoftStop = 6 * time.Second
	// DefaultDrain is the recommended River drain budget for mail workers.
	DefaultDrain = 8 * time.Second
)

// Sender transmits one rendered Message through a mail provider or SMTP server.
// A send may be accepted before the worker can save its receipt. A retry uses
// the same DeliveryID, which adapters should use when the provider supports
// idempotency. SMTP can deliver duplicates on retry.
//
// A successful receipt must pass [mail.Receipt.Valid]. Return [mail.ErrPermanent]
// for a permanent refusal and a *mail.RateLimitError for throttling, with a
// positive RetryAfter to delay the next attempt within the job's retry budget.
// Other failures use the normal River retry schedule. If the parent context
// and the send both report cancellation, the worker returns context.Canceled
// without recording an attempt.
type Sender interface {
	Send(ctx context.Context, msg mail.Message) (mail.Receipt, error)
}

// CheckAccess verifies that pool holds the worker's required privileges on app.mail_deliveries.
func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if pool == nil {
		return jobs.ErrAccess
	}
	var ok bool
	err := pool.QueryRow(ctx, `SELECT has_table_privilege('app.mail_deliveries', 'SELECT')
		AND (SELECT bool_and(has_column_privilege('app.mail_deliveries', col, 'UPDATE'))
			FROM unnest(ARRAY['status','provider_name','provider_message_id',
				'attempt_count','last_error_code','river_job_id','finalized_at']) AS col)`).Scan(&ok)
	if err != nil || !ok {
		return jobs.ErrAccess
	}
	return nil
}

// ValidateTimeouts checks that prepare and send budgets fit within a single River attempt.
// Zero values are replaced with defaultPrepareTimeout (1.5s) and mail.DefaultSendTimeout (5s)
// before checking prepare <= MaxPrepareTimeout, send <= mail.MaxSendTimeout, and sum <= 8.5s.
func ValidateTimeouts(prepare, send time.Duration) error {
	if prepare < 0 || prepare > MaxPrepareTimeout || send < 0 || send > mail.MaxSendTimeout ||
		cmp.Or(prepare, defaultPrepareTimeout)+cmp.Or(send, mail.DefaultSendTimeout) > maxWorkTimeout {
		return jobs.ErrRegistry
	}
	return nil
}

// Worker processes mail_send_v1 jobs using exactly one preparation mode:
//   - PrepareTx runs inside the initial PostgreSQL transaction with FOR UPDATE row locking
//     (local-DB mode); non-template errors roll back and return directly to River.
//   - Prepare runs outside PostgreSQL transactions (remote RPC mode); non-template errors
//     record a retry with a recognized reason, falling back to ErrSourceUnavailable.
//     Matching parent cancellation returns immediately.
//
// Return Ready, Cancel, or Retry with a nil callback error. An explicit Retry
// records an attempt in either mode. A callback error takes precedence over its decision.
type Worker struct {
	river.WorkerDefaults[mailenqueue.Args]
	Pool           *pgxpool.Pool
	Sender         Sender
	Prepare        func(ctx context.Context, d Delivery) (Prepared, error)
	PrepareTx      func(ctx context.Context, tx pgx.Tx, d Delivery) (Prepared, error)
	PrepareTimeout time.Duration
	SendTimeout    time.Duration
}

// ValidateWorker checks worker wiring before registration with River.
func (w *Worker) ValidateWorker() error {
	if w == nil || w.Pool == nil || w.Sender == nil || (w.Prepare == nil) == (w.PrepareTx == nil) {
		return jobs.ErrRegistry
	}
	return ValidateTimeouts(w.PrepareTimeout, w.SendTimeout)
}

// Work executes one mail_send_v1 job attempt. The send deadline gates dispatch.
// Expiry cannot recall a message already submitted to a transport.
func (w *Worker) Work(ctx context.Context, job *river.Job[mailenqueue.Args]) error {
	if w.ValidateWorker() != nil {
		return jobs.ErrRegistry
	}
	if !strict.ValidUUID(job.Args.DeliveryID) {
		return river.JobCancel(mail.ErrPermanent)
	}
	ready, err := w.prepareOrFinishAttempt(ctx, job)
	if err != nil || ready == nil {
		return err
	}
	delivery := ready.attempt.delivery
	msg, err := buildMessage(delivery, ready.prepared)
	if err != nil {
		return w.finishPreparation(ctx, job, delivery.ID, prepDecision{action: prepFailRender})
	}
	if ready.attempt.expiredAt(time.Now()) {
		return w.finishPreparation(ctx, job, delivery.ID, prepDecision{action: prepCancel, cancelReason: expiredReason})
	}
	sendCtx, cancel := context.WithTimeout(ctx, cmp.Or(w.SendTimeout, mail.DefaultSendTimeout))
	receipt, sendErr := w.Sender.Send(sendCtx, msg)
	cancel()
	if sendErr == nil {
		if receipt.Valid() {
			return w.markSent(ctx, job, delivery.ID, receipt)
		}
		sendErr = mail.ErrRetryable
	}
	return w.handleSendError(ctx, job, sendErr)
}

// NextRetry honors Retry-After without refunding the attempt as JobSnooze would.
// Zero delegates to River's retry policy.
func (*Worker) NextRetry(job *river.Job[mailenqueue.Args]) time.Time {
	return job.Args.RetryAt
}

type deliveryAttempt struct {
	delivery     Delivery
	sendDeadline time.Time
}

func (a deliveryAttempt) expiredAt(now time.Time) bool {
	return !now.Before(a.sendDeadline)
}

type readyDelivery struct {
	attempt  deliveryAttempt
	prepared Prepared
}

type deliveryRow struct {
	attempt deliveryAttempt
	status  string
	found   bool
}

func (w *Worker) prepareOrFinishAttempt(ctx context.Context, job *river.Job[mailenqueue.Args]) (*readyDelivery, error) {
	var ready *readyDelivery
	var pendingRPC *deliveryAttempt
	var jobErr error
	localMode := w.PrepareTx != nil
	err := postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error {
		row, err := loadDelivery(ctx, tx, job.Args.DeliveryID, localMode)
		if err != nil {
			return err
		}
		if !row.found {
			jobErr = river.JobCancel(mail.ErrPermanent)
			return nil
		}
		if row.status != "pending" {
			_, err = river.JobCompleteTx[*riverpgxv5.Driver](ctx, tx, job)
			return err
		}
		if row.attempt.expiredAt(time.Now()) {
			return cancelTx(ctx, tx, job, row.attempt.delivery.ID, expiredReason)
		}
		if !localMode {
			pendingRPC = &row.attempt
			return nil
		}
		prepCtx, cancel := context.WithTimeout(ctx, cmp.Or(w.PrepareTimeout, defaultPrepareTimeout))
		prep, prepErr := w.PrepareTx(prepCtx, tx, row.attempt.delivery)
		cancel()
		decision, err := classifyPrepared(prep, prepErr)
		if err != nil {
			return err
		}
		if decision.action == prepProceed {
			ready = &readyDelivery{attempt: row.attempt, prepared: prep}
			return nil
		}
		var txErr error
		jobErr, txErr = finishPreparationTx(ctx, tx, job, row.attempt.delivery.ID, decision)
		return txErr
	})
	if err != nil {
		return nil, err
	}
	if pendingRPC == nil {
		return ready, jobErr
	}

	return w.prepareRemote(ctx, job, *pendingRPC)
}

func (w *Worker) prepareRemote(ctx context.Context, job *river.Job[mailenqueue.Args], attempt deliveryAttempt) (*readyDelivery, error) {
	prepCtx, cancel := context.WithTimeout(ctx, cmp.Or(w.PrepareTimeout, defaultPrepareTimeout))
	prep, prepErr := w.Prepare(prepCtx, attempt.delivery)
	cancel()
	if ctx.Err() == context.Canceled && errors.Is(prepErr, context.Canceled) {
		return nil, context.Canceled
	}
	decision, err := classifyPrepared(prep, prepErr)
	if err != nil {
		decision = prepDecision{action: prepRecordRetry, reason: safeReason(err, ErrSourceUnavailable)}
	}
	if decision.action == prepProceed {
		return &readyDelivery{attempt: attempt, prepared: prep}, nil
	}
	return nil, w.finishPreparation(ctx, job, attempt.delivery.ID, decision)
}

func (w *Worker) finishPreparation(ctx context.Context, job *river.Job[mailenqueue.Args], deliveryID string, decision prepDecision) error {
	var jobErr error
	err := postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error {
		var txErr error
		jobErr, txErr = finishPreparationTx(ctx, tx, job, deliveryID, decision)
		return txErr
	})
	if err != nil {
		return err
	}
	return jobErr
}

// finishPreparationTx reports the job outcome separately from a persistence error.
func finishPreparationTx(
	ctx context.Context, tx pgx.Tx, job *river.Job[mailenqueue.Args],
	deliveryID string, decision prepDecision,
) (jobErr, txErr error) {
	switch decision.action {
	case prepCancel:
		return nil, cancelTx(ctx, tx, job, deliveryID, decision.cancelReason)
	case prepFailRender:
		return river.JobCancel(ErrRenderFailed), failTx(ctx, tx, deliveryID, job.ID, ErrRenderFailed)
	case prepRecordRetry:
		return decision.reason, recordAttemptTx(ctx, tx, deliveryID, job.ID, decision.reason)
	default:
		return nil, jobs.ErrRegistry
	}
}

func (w *Worker) markSent(ctx context.Context, job *river.Job[mailenqueue.Args], deliveryID string, r mail.Receipt) error {
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), persistTimeout)
	defer cancel()
	return postgres.Transact(persistCtx, w.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(persistCtx, `UPDATE app.mail_deliveries
			SET status = 'sent', provider_name = $2, provider_message_id = $3,
				attempt_count = attempt_count + 1, last_error_code = NULL,
				river_job_id = $4, finalized_at = now()
			WHERE delivery_id = $1 AND status = 'pending'`,
			deliveryID, r.Provider, r.MessageID, job.ID); err != nil {
			return err
		}
		_, err := river.JobCompleteTx[*riverpgxv5.Driver](persistCtx, tx, job)
		return err
	})
}

func (w *Worker) handleSendError(ctx context.Context, job *river.Job[mailenqueue.Args], sendErr error) error {
	deliveryID, jobID := job.Args.DeliveryID, job.ID
	if ctx.Err() == context.Canceled && errors.Is(sendErr, context.Canceled) {
		return context.Canceled
	}
	if errors.Is(sendErr, mail.ErrPermanent) {
		if err := postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error { return failTx(ctx, tx, deliveryID, jobID, mail.ErrPermanent) }); err != nil {
			return err
		}
		return river.JobCancel(mail.ErrPermanent)
	}
	var code reason.Error
	if rl, ok := errors.AsType[*mail.RateLimitError](sendErr); ok && rl != nil {
		code = mail.ErrRateLimited
		if rl.RetryAfter > 0 {
			job.Args.RetryAt = time.Now().Add(rl.RetryAfter)
		}
	} else {
		code = safeReason(sendErr, mail.ErrRetryable)
	}
	if err := postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error { return recordAttemptTx(ctx, tx, deliveryID, jobID, code) }); err != nil {
		return err
	}
	return code
}

func loadDelivery(ctx context.Context, tx pgx.Tx, id string, lock bool) (deliveryRow, error) {
	query := `SELECT source_id, template_name, template_version,
		send_by, status, statement_timestamp()
		FROM app.mail_deliveries WHERE delivery_id = $1`
	if lock {
		query += ` FOR UPDATE`
	}
	delivery := Delivery{ID: id}
	var status string
	// Decode send_by as time.Time so PostgreSQL infinity is rejected.
	var sendBy, dbStatementStart time.Time
	queryStart := time.Now()
	err := tx.QueryRow(ctx, query, id).Scan(
		&delivery.SourceID, &delivery.TemplateName, &delivery.TemplateVersion,
		&sendBy, &status, &dbStatementStart,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return deliveryRow{}, nil
	}
	if err != nil {
		return deliveryRow{}, err
	}
	// Use the database's remaining window on the worker's monotonic clock.
	// Counting from query start includes time spent waiting for the row lock.
	return deliveryRow{
		attempt: deliveryAttempt{delivery: delivery, sendDeadline: queryStart.Add(sendBy.Sub(dbStatementStart))},
		status:  status,
		found:   true,
	}, nil
}

func cancelTx(ctx context.Context, tx pgx.Tx, job *river.Job[mailenqueue.Args], deliveryID, reason string) error {
	if !strict.CleanBounded(reason, 64) {
		reason = ""
	}
	if _, err := tx.Exec(ctx, `UPDATE app.mail_deliveries
		SET status = 'cancelled', last_error_code = NULLIF($2, ''), river_job_id = $3, finalized_at = now()
		WHERE delivery_id = $1 AND status = 'pending'`,
		deliveryID, reason, job.ID); err != nil {
		return err
	}
	_, err := river.JobCompleteTx[*riverpgxv5.Driver](ctx, tx, job)
	return err
}

func failTx(ctx context.Context, tx pgx.Tx, deliveryID string, jobID int64, code reason.Error) error {
	_, err := tx.Exec(ctx, `UPDATE app.mail_deliveries
		SET status = 'failed', attempt_count = attempt_count + 1,
			last_error_code = $2, river_job_id = $3, finalized_at = now()
		WHERE delivery_id = $1 AND status = 'pending'`,
		deliveryID, code.Error(), jobID)
	return err
}

func recordAttemptTx(ctx context.Context, tx pgx.Tx, deliveryID string, jobID int64, code reason.Error) error {
	_, err := tx.Exec(ctx, `UPDATE app.mail_deliveries
		SET attempt_count = attempt_count + 1, last_error_code = $2, river_job_id = $3
		WHERE delivery_id = $1 AND status = 'pending'`,
		deliveryID, code.Error(), jobID)
	return err
}

func buildMessage(d Delivery, p Prepared) (mail.Message, error) {
	if !strict.ValidBareEmail(p.to) || (p.replyTo != "" && !strict.ValidBareEmail(p.replyTo)) {
		return mail.Message{}, ErrRenderFailed
	}
	rendered, err := p.rendered.Normalize()
	if err != nil {
		return mail.Message{}, ErrRenderFailed
	}
	return mail.Message{
		DeliveryID:      d.ID,
		To:              p.to,
		ReplyTo:         p.replyTo,
		Subject:         rendered.Subject,
		Text:            rendered.Text,
		HTML:            rendered.HTML,
		TemplateName:    d.TemplateName,
		TemplateVersion: d.TemplateVersion,
	}, nil
}

func safeReason(err error, fallback reason.Error) reason.Error {
	if r, ok := errors.AsType[reason.Error](err); ok && r.Error() != "" {
		return r
	}
	if errors.Is(err, mail.ErrRateLimited) {
		return mail.ErrRateLimited
	}
	return fallback
}
