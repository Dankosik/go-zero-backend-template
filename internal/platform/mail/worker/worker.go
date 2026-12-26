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
	MaxPrepareTimeout     = 3 * time.Second
	maxWorkTimeout        = 8500 * time.Millisecond
	persistTimeout        = 1500 * time.Millisecond
	expiredReason         = "expired"
	DefaultSoftStop       = 6 * time.Second
	DefaultDrain          = 8 * time.Second
)

type Sender interface {
	Send(ctx context.Context, msg mail.Message) (mail.Receipt, error)
}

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

func ValidateTimeouts(prepare, send time.Duration) error {
	if prepare < 0 || prepare > MaxPrepareTimeout || send < 0 || send > mail.MaxSendTimeout ||
		cmp.Or(prepare, defaultPrepareTimeout)+cmp.Or(send, mail.DefaultSendTimeout) > maxWorkTimeout {
		return jobs.ErrRegistry
	}
	return nil
}

type Worker struct {
	river.WorkerDefaults[mailenqueue.Args]
	Pool           *pgxpool.Pool
	Sender         Sender
	Prepare        func(ctx context.Context, d Delivery) (Prepared, error)
	PrepareTx      func(ctx context.Context, tx pgx.Tx, d Delivery) (Prepared, error)
	PrepareTimeout time.Duration
	SendTimeout    time.Duration
}

func (w *Worker) ValidateWorker() error {
	if w == nil || w.Pool == nil || w.Sender == nil || (w.Prepare == nil) == (w.PrepareTx == nil) {
		return jobs.ErrRegistry
	}
	return ValidateTimeouts(w.PrepareTimeout, w.SendTimeout)
}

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
}

func (w *Worker) prepareOrFinishAttempt(ctx context.Context, job *river.Job[mailenqueue.Args]) (*readyDelivery, error) {
	if w.PrepareTx == nil {
		var row deliveryRow
		err := w.Pool.AcquireFunc(ctx, func(conn *pgxpool.Conn) error {
			var err error
			row, err = loadDelivery(ctx, conn, job.Args.DeliveryID, false)
			return err
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, river.JobCancel(mail.ErrPermanent)
		}
		if err != nil {
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if row.canPrepare() {
			return w.prepareRemote(ctx, job, row.attempt)
		}
		return nil, postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error {
			return row.finishTx(ctx, tx, job)
		})
	}
	var ready *readyDelivery
	var jobErr error
	err := postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error {
		row, err := loadDelivery(ctx, tx, job.Args.DeliveryID, true)
		if errors.Is(err, pgx.ErrNoRows) {
			jobErr = river.JobCancel(mail.ErrPermanent)
			return nil
		}
		if err != nil {
			return err
		}
		if !row.canPrepare() {
			return row.finishTx(ctx, tx, job)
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
	return ready, jobErr
}

func (row deliveryRow) canPrepare() bool {
	return row.status == "pending" && !row.attempt.expiredAt(time.Now())
}

func (row deliveryRow) finishTx(ctx context.Context, tx pgx.Tx, job *river.Job[mailenqueue.Args]) error {
	if row.status == "pending" {
		return cancelTx(ctx, tx, job, row.attempt.delivery.ID, expiredReason)
	}
	_, err := river.JobCompleteTx[*riverpgxv5.Driver](ctx, tx, job)
	return err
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
	code, delay := sendRetry(sendErr)
	if delay > 0 {
		job.Args.RetryAt = time.Now().Add(delay)
	}
	if err := postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error { return recordAttemptTx(ctx, tx, deliveryID, jobID, code) }); err != nil {
		return err
	}
	return code
}

func sendRetry(err error) (reason.Error, time.Duration) {
	if rl, ok := errors.AsType[*mail.RateLimitError](err); ok && rl != nil {
		return mail.ErrRateLimited, rl.RetryAfter
	}
	return safeReason(err, mail.ErrRetryable), 0
}

type rowQuerier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func loadDelivery(ctx context.Context, db rowQuerier, id string, lock bool) (deliveryRow, error) {
	const read = `SELECT source_id, template_name, template_version,
		send_by, status, statement_timestamp()
		FROM app.mail_deliveries WHERE delivery_id = $1`
	query := read
	if lock {
		query = read + ` FOR UPDATE`
	}
	delivery := Delivery{ID: id}
	var status string
	var sendBy, dbStatementStart time.Time
	queryStart := time.Now()
	err := db.QueryRow(ctx, query, id).Scan(
		&delivery.SourceID, &delivery.TemplateName, &delivery.TemplateVersion,
		&sendBy, &status, &dbStatementStart,
	)
	if err != nil {
		return deliveryRow{}, err
	}
	return deliveryRow{
		attempt: deliveryAttempt{delivery: delivery, sendDeadline: queryStart.Add(sendBy.Sub(dbStatementStart))},
		status:  status,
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
