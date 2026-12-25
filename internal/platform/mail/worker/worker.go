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
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	mailtemplate "example.com/backend/internal/platform/mail/template"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/strict"
)

const (
	defaultPrepareTimeout = 1500 * time.Millisecond
	// MaxPrepareTimeout bounds source-data lookup before outbound delivery.
	MaxPrepareTimeout  = 3 * time.Second
	defaultSendTimeout = 5 * time.Second
	maxSendTimeout     = 7 * time.Second
	maxWorkTimeout     = 8500 * time.Millisecond
	persistTimeout     = 1500 * time.Millisecond
	// DefaultSoftStop is the recommended River soft-stop budget for mail workers.
	DefaultSoftStop = 6 * time.Second
	// DefaultDrain is the recommended River drain budget for mail workers.
	DefaultDrain = 8 * time.Second
)

// Message is the fully rendered email handed to a Sender adapter.
type Message struct {
	DeliveryID      string
	From            string
	ReplyTo         string
	To              string
	Subject         string
	Text            string
	HTML            string
	TemplateName    string
	TemplateVersion int64
}

// Receipt records provider acceptance of a sent email.
type Receipt struct {
	Provider  string
	MessageID string
}

// Sender transmits one rendered Message through a mail provider or SMTP server.
type Sender interface {
	Send(ctx context.Context, msg Message) (Receipt, error)
}

// Delivery is the durable delivery intent loaded from app.mail_deliveries.
type Delivery struct {
	ID              string
	DeliveryKey     string
	SourceKind      string
	SourceID        string
	TemplateName    string
	TemplateVersion int64
	SendBy          time.Time
}

// Prepared holds the business eligibility decision and rendered email content.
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

// Ready builds an eligible Prepared email from a rendered template.
func Ready(to string, rendered mailtemplate.Rendered) Prepared {
	return Prepared{
		Eligible: true,
		To:       to,
		Subject:  rendered.Subject,
		Text:     rendered.Text,
		HTML:     rendered.HTML,
	}
}

// Cancel marks a delivery ineligible so the worker finalizes it as cancelled.
func Cancel(reason string) Prepared { return Prepared{CancelReason: reason} }

// Retry defers delivery when source data is transiently incomplete or unavailable.
func Retry(err error) Prepared { return Prepared{RetryErr: cmp.Or[error](err, ErrRetryable)} }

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

// ValidateTimeouts checks that prepare and send budgets fit within a River job attempt.
func ValidateTimeouts(prepare, send time.Duration) error {
	if prepare < 0 || prepare > MaxPrepareTimeout || send < 0 || send > maxSendTimeout ||
		cmp.Or(prepare, defaultPrepareTimeout)+cmp.Or(send, defaultSendTimeout) > maxWorkTimeout {
		return jobs.ErrRegistry
	}
	return nil
}

// Worker processes mail_send_v1 jobs using either local SQL (PrepareTx) or remote RPC (Prepare).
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

// Work executes one mail_send_v1 job attempt.
func (w *Worker) Work(ctx context.Context, job *river.Job[mailenqueue.Args]) error {
	if w.ValidateWorker() != nil {
		return jobs.ErrRegistry
	}
	if !strict.ValidUUID(job.Args.DeliveryID) {
		return river.JobCancel(ErrPermanent)
	}
	loaded, err := w.loadAndPrepare(ctx, job)
	if loaded.done || err != nil {
		return err
	}
	msg, err := buildMessage(loaded.delivery, loaded.prepared)
	if err != nil {
		if persistErr := w.persist(ctx, func(tx pgx.Tx) error { return failTx(ctx, tx, loaded.delivery.ID, job.ID, ErrRenderFailed) }); persistErr != nil {
			return persistErr
		}
		return river.JobCancel(ErrRenderFailed)
	}
	sendCtx, cancel := context.WithTimeout(ctx, cmp.Or(w.SendTimeout, defaultSendTimeout))
	receipt, sendErr := w.Sender.Send(sendCtx, msg)
	cancel()
	if sendErr == nil {
		if strict.CleanBounded(receipt.Provider, 64) && strict.CleanBounded(receipt.MessageID, 256) {
			return w.markSent(ctx, job, loaded.delivery.ID, receipt)
		}
		sendErr = ErrRetryable
	}
	return w.handleSendError(ctx, loaded.delivery.ID, job.ID, sendErr)
}

type loadedDelivery struct {
	delivery Delivery
	prepared Prepared
	done     bool
}

type prepOutcome struct {
	prepared Prepared
	done     bool
	jobErr   error
}

type deliveryRow struct {
	delivery Delivery
	status   string
	expired  bool
	found    bool
}

func (w *Worker) loadAndPrepare(ctx context.Context, job *river.Job[mailenqueue.Args]) (loadedDelivery, error) {
	var (
		out    loadedDelivery
		jobErr error
	)
	err := w.persist(ctx, func(tx pgx.Tx) error {
		row, err := loadDelivery(ctx, tx, job.Args.DeliveryID, w.PrepareTx != nil)
		if err != nil {
			return err
		}
		if !row.found {
			jobErr = river.JobCancel(ErrPermanent)
			return nil
		}
		out.delivery = row.delivery
		if row.status != "pending" {
			_, err = river.JobCompleteTx[*riverpgxv5.Driver](ctx, tx, job)
			out.done = err == nil
			return err
		}
		if row.expired {
			out.done = true
			return cancelTx(ctx, tx, job, out.delivery.ID, "expired")
		}
		if w.PrepareTx == nil {
			return nil
		}
		prepCtx, cancel := context.WithTimeout(ctx, cmp.Or(w.PrepareTimeout, defaultPrepareTimeout))
		prep, prepErr := w.PrepareTx(prepCtx, tx, out.delivery)
		cancel()
		res, err := applyPreparedTx(ctx, tx, job, out.delivery.ID, prep, prepErr, false)
		out.prepared, out.done, jobErr = res.prepared, res.done, res.jobErr
		return err
	})
	if err != nil || out.done || jobErr != nil || w.PrepareTx != nil {
		return out, cmp.Or(err, jobErr)
	}
	prepCtx, cancel := context.WithTimeout(ctx, cmp.Or(w.PrepareTimeout, defaultPrepareTimeout))
	prep, prepErr := w.Prepare(prepCtx, out.delivery)
	cancel()
	if ctx.Err() == context.Canceled && errors.Is(prepErr, context.Canceled) {
		return loadedDelivery{}, context.Canceled
	}
	if prepErr == nil && prep.RetryErr == nil && prep.Eligible {
		out.prepared = prep
		return out, nil
	}
	err = w.persist(ctx, func(tx pgx.Tx) error {
		res, err := applyPreparedTx(ctx, tx, job, out.delivery.ID, prep, prepErr, true)
		out.prepared, out.done, jobErr = res.prepared, res.done, res.jobErr
		return err
	})
	return out, cmp.Or(err, jobErr)
}

func applyPreparedTx(
	ctx context.Context, tx pgx.Tx, job *river.Job[mailenqueue.Args],
	deliveryID string, prep Prepared, prepErr error, remote bool,
) (prepOutcome, error) {
	if prepErr != nil {
		if errors.Is(prepErr, mailtemplate.ErrUnknown) || errors.Is(prepErr, mailtemplate.ErrInvalid) {
			return prepOutcome{jobErr: river.JobCancel(ErrRenderFailed)}, failTx(ctx, tx, deliveryID, job.ID, ErrRenderFailed)
		}
		if !remote {
			return prepOutcome{}, prepErr
		}
		code := safeReason(prepErr, ErrSourceUnavailable)
		return prepOutcome{jobErr: code}, recordAttemptTx(ctx, tx, deliveryID, job.ID, code)
	}
	if prep.RetryErr != nil {
		code := safeReason(prep.RetryErr, ErrRetryable)
		return prepOutcome{jobErr: code}, recordAttemptTx(ctx, tx, deliveryID, job.ID, code)
	}
	if !prep.Eligible {
		return prepOutcome{done: true}, cancelTx(ctx, tx, job, deliveryID, prep.CancelReason)
	}
	return prepOutcome{prepared: prep}, nil
}

func (w *Worker) markSent(ctx context.Context, job *river.Job[mailenqueue.Args], deliveryID string, r Receipt) error {
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), persistTimeout)
	defer cancel()
	return w.persist(persistCtx, func(tx pgx.Tx) error {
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

func (w *Worker) handleSendError(ctx context.Context, deliveryID string, jobID int64, sendErr error) error {
	if ctx.Err() == context.Canceled && errors.Is(sendErr, context.Canceled) {
		return context.Canceled
	}
	if errors.Is(sendErr, ErrPermanent) {
		if err := w.persist(ctx, func(tx pgx.Tx) error { return failTx(ctx, tx, deliveryID, jobID, ErrPermanent) }); err != nil {
			return err
		}
		return river.JobCancel(ErrPermanent)
	}
	if rl, ok := errors.AsType[*RateLimitError](sendErr); ok && rl != nil {
		if err := w.persist(ctx, func(tx pgx.Tx) error { return recordAttemptTx(ctx, tx, deliveryID, jobID, ErrRateLimited) }); err != nil {
			return err
		}
		if rl.RetryAfter > 0 {
			return river.JobSnooze(rl.RetryAfter)
		}
		return ErrRateLimited
	}
	code := safeReason(sendErr, ErrRetryable)
	if err := w.persist(ctx, func(tx pgx.Tx) error { return recordAttemptTx(ctx, tx, deliveryID, jobID, code) }); err != nil {
		return err
	}
	return code
}

func (w *Worker) persist(ctx context.Context, fn func(pgx.Tx) error) error {
	tx, err := w.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer func() { _ = postgres.Rollback(ctx, tx) }()
	if err := fn(tx); err != nil {
		return err
	}
	return postgres.Commit(ctx, tx)
}

func loadDelivery(ctx context.Context, tx pgx.Tx, id string, lock bool) (deliveryRow, error) {
	query := `SELECT delivery_key, source_kind, source_id, template_name, template_version,
		send_by, status, (now() > send_by)
		FROM app.mail_deliveries WHERE delivery_id = $1`
	if lock {
		query += ` FOR UPDATE`
	}
	row := deliveryRow{delivery: Delivery{ID: id}, found: true}
	err := tx.QueryRow(ctx, query, id).Scan(
		&row.delivery.DeliveryKey, &row.delivery.SourceKind, &row.delivery.SourceID, &row.delivery.TemplateName,
		&row.delivery.TemplateVersion, &row.delivery.SendBy, &row.status, &row.expired,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return deliveryRow{}, nil
	}
	if err != nil {
		return deliveryRow{}, err
	}
	return row, nil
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

func failTx(ctx context.Context, tx pgx.Tx, deliveryID string, jobID int64, code reasonError) error {
	_, err := tx.Exec(ctx, `UPDATE app.mail_deliveries
		SET status = 'failed', attempt_count = attempt_count + 1,
			last_error_code = $2, river_job_id = $3, finalized_at = now()
		WHERE delivery_id = $1 AND status = 'pending'`,
		deliveryID, string(code), jobID)
	return err
}

func recordAttemptTx(ctx context.Context, tx pgx.Tx, deliveryID string, jobID int64, code reasonError) error {
	_, err := tx.Exec(ctx, `UPDATE app.mail_deliveries
		SET attempt_count = attempt_count + 1, last_error_code = $2, river_job_id = $3
		WHERE delivery_id = $1 AND status = 'pending'`,
		deliveryID, string(code), jobID)
	return err
}

func buildMessage(d Delivery, p Prepared) (Message, error) {
	if !strict.ValidBareEmail(p.To) || (p.ReplyTo != "" && !strict.ValidBareEmail(p.ReplyTo)) {
		return Message{}, ErrRenderFailed
	}
	rendered, err := mailtemplate.Rendered{Subject: p.Subject, Text: p.Text, HTML: p.HTML}.Normalize()
	if err != nil {
		return Message{}, ErrRenderFailed
	}
	return Message{
		DeliveryID:      d.ID,
		To:              p.To,
		ReplyTo:         p.ReplyTo,
		Subject:         rendered.Subject,
		Text:            rendered.Text,
		HTML:            rendered.HTML,
		TemplateName:    d.TemplateName,
		TemplateVersion: d.TemplateVersion,
	}, nil
}

func safeReason(err error, fallback reasonError) reasonError {
	if r, ok := errors.AsType[reasonError](err); ok && r != "" {
		return r
	}
	if errors.Is(err, ErrRateLimited) {
		return ErrRateLimited
	}
	return fallback
}
