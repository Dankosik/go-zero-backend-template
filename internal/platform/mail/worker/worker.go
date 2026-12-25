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
	MaxPrepareTimeout = 3 * time.Second
	// DefaultSendTimeout is the default per-send deadline within one River attempt.
	DefaultSendTimeout = 5 * time.Second
	// MinSendTimeout is the minimum allowed positive per-send timeout for mail adapters.
	MinSendTimeout = 100 * time.Millisecond
	// MaxSendTimeout is the maximum allowed per-send timeout within one River attempt.
	MaxSendTimeout = 7 * time.Second
	maxWorkTimeout = 8500 * time.Millisecond
	persistTimeout = 1500 * time.Millisecond
	// DefaultSoftStop is the recommended River soft-stop budget for mail workers.
	DefaultSoftStop = 6 * time.Second
	// DefaultDrain is the recommended River drain budget for mail workers.
	DefaultDrain = 8 * time.Second
)

// ResolveSendTimeoutMillis converts a configured millisecond timeout into a bounded
// per-send duration. Zero selects DefaultSendTimeout; values outside
// [MinSendTimeout, MaxSendTimeout] return ok == false.
func ResolveSendTimeoutMillis(ms int64) (time.Duration, bool) {
	if ms == 0 {
		return DefaultSendTimeout, true
	}
	d := time.Duration(ms) * time.Millisecond
	if d < MinSendTimeout || d > MaxSendTimeout {
		return 0, false
	}
	return d, true
}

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

type preparedKind uint8

const (
	preparedCancel preparedKind = iota
	preparedReady
	preparedRetry
)

// Prepared holds the mutually exclusive business eligibility decision and rendered email content.
// Construct values via Ready, Cancel, or Retry; its zero value cancels delivery without a reason.
type Prepared struct {
	kind         preparedKind
	to           string
	replyTo      string
	rendered     mailtemplate.Rendered
	cancelReason string
	retryErr     error
}

// Ready builds an eligible Prepared email from a rendered template.
func Ready(to string, rendered mailtemplate.Rendered) Prepared {
	return Prepared{
		kind:     preparedReady,
		to:       to,
		rendered: rendered,
	}
}

// WithReplyTo returns a copy of p with an optional per-message Reply-To override.
func (p Prepared) WithReplyTo(replyTo string) Prepared {
	p.replyTo = replyTo
	return p
}

// Cancel marks a delivery ineligible so the worker finalizes it as cancelled.
func Cancel(reason string) Prepared { return Prepared{kind: preparedCancel, cancelReason: reason} }

// Retry defers delivery when source data is transiently incomplete or unavailable.
func Retry(err error) Prepared {
	return Prepared{kind: preparedRetry, retryErr: cmp.Or[error](err, ErrRetryable)}
}

// IsReady reports whether p is eligible for sending and returns its recipient and rendered content.
func (p Prepared) IsReady() (to string, rendered mailtemplate.Rendered, ok bool) {
	if p.kind != preparedReady {
		return "", mailtemplate.Rendered{}, false
	}
	return p.to, p.rendered, true
}

// CancelReason reports whether p cancels delivery and returns its optional reason code.
func (p Prepared) CancelReason() (reason string, ok bool) {
	if p.kind != preparedCancel {
		return "", false
	}
	return p.cancelReason, true
}

// RetryErr returns the retryable error when p defers delivery, or nil otherwise.
func (p Prepared) RetryErr() error {
	if p.kind != preparedRetry {
		return nil
	}
	return p.retryErr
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
// Zero values are replaced with defaultPrepareTimeout (1.5s) and DefaultSendTimeout (5s)
// before checking prepare <= MaxPrepareTimeout, send <= MaxSendTimeout, and sum <= 8.5s.
func ValidateTimeouts(prepare, send time.Duration) error {
	if prepare < 0 || prepare > MaxPrepareTimeout || send < 0 || send > MaxSendTimeout ||
		cmp.Or(prepare, defaultPrepareTimeout)+cmp.Or(send, DefaultSendTimeout) > maxWorkTimeout {
		return jobs.ErrRegistry
	}
	return nil
}

// Worker processes mail_send_v1 jobs using exactly one preparation mode:
//   - PrepareTx runs inside the initial PostgreSQL transaction with FOR UPDATE row locking
//     (local-DB mode); non-template errors roll back and return directly to River.
//   - Prepare runs outside PostgreSQL transactions (remote RPC mode); non-template errors
//     record an attempt with ErrSourceUnavailable and return retryably.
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
		if persistErr := w.withTx(ctx, func(tx pgx.Tx) error { return failTx(ctx, tx, loaded.delivery.ID, job.ID, ErrRenderFailed) }); persistErr != nil {
			return persistErr
		}
		return river.JobCancel(ErrRenderFailed)
	}
	sendCtx, cancel := context.WithTimeout(ctx, cmp.Or(w.SendTimeout, DefaultSendTimeout))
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

type prepAction uint8

const (
	prepProceed prepAction = iota
	prepCancel
	prepFailRender
	prepRecordRetry
	prepReturnErr
)

type prepDecision struct {
	action       prepAction
	prepared     Prepared
	cancelReason string
	reason       reasonError
	rawErr       error
}

type deliveryRow struct {
	delivery Delivery
	status   string
	expired  bool
	found    bool
}

func classifyPrepared(prep Prepared, prepErr error, remote bool) prepDecision {
	if prepErr != nil {
		if errors.Is(prepErr, mailtemplate.ErrUnknown) || errors.Is(prepErr, mailtemplate.ErrInvalid) {
			return prepDecision{action: prepFailRender, reason: ErrRenderFailed}
		}
		if !remote {
			return prepDecision{action: prepReturnErr, rawErr: prepErr}
		}
		return prepDecision{action: prepRecordRetry, reason: safeReason(prepErr, ErrSourceUnavailable)}
	}
	switch prep.kind {
	case preparedRetry:
		return prepDecision{action: prepRecordRetry, reason: safeReason(prep.retryErr, ErrRetryable)}
	case preparedReady:
		return prepDecision{action: prepProceed, prepared: prep}
	default:
		return prepDecision{action: prepCancel, cancelReason: prep.cancelReason}
	}
}

func (w *Worker) loadAndPrepare(ctx context.Context, job *river.Job[mailenqueue.Args]) (loadedDelivery, error) {
	var (
		out    loadedDelivery
		jobErr error
	)
	localMode := w.PrepareTx != nil
	err := w.withTx(ctx, func(tx pgx.Tx) error {
		row, err := loadDelivery(ctx, tx, job.Args.DeliveryID, localMode)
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
		if !localMode {
			return nil
		}
		prepCtx, cancel := context.WithTimeout(ctx, cmp.Or(w.PrepareTimeout, defaultPrepareTimeout))
		prep, prepErr := w.PrepareTx(prepCtx, tx, out.delivery)
		cancel()
		return applyDecisionTx(ctx, tx, job, out.delivery.ID, classifyPrepared(prep, prepErr, false), &out, &jobErr)
	})
	if err != nil || out.done || jobErr != nil || localMode {
		return out, cmp.Or(err, jobErr)
	}
	prepCtx, cancel := context.WithTimeout(ctx, cmp.Or(w.PrepareTimeout, defaultPrepareTimeout))
	prep, prepErr := w.Prepare(prepCtx, out.delivery)
	cancel()
	if ctx.Err() == context.Canceled && errors.Is(prepErr, context.Canceled) {
		return loadedDelivery{}, context.Canceled
	}
	decision := classifyPrepared(prep, prepErr, true)
	if decision.action == prepProceed {
		out.prepared = decision.prepared
		return out, nil
	}
	err = w.withTx(ctx, func(tx pgx.Tx) error {
		return applyDecisionTx(ctx, tx, job, out.delivery.ID, decision, &out, &jobErr)
	})
	return out, cmp.Or(err, jobErr)
}

func applyDecisionTx(
	ctx context.Context, tx pgx.Tx, job *river.Job[mailenqueue.Args],
	deliveryID string, decision prepDecision, out *loadedDelivery, jobErr *error,
) error {
	switch decision.action {
	case prepProceed:
		out.prepared = decision.prepared
		return nil
	case prepCancel:
		out.done = true
		return cancelTx(ctx, tx, job, deliveryID, decision.cancelReason)
	case prepFailRender:
		*jobErr = river.JobCancel(decision.reason)
		return failTx(ctx, tx, deliveryID, job.ID, decision.reason)
	case prepRecordRetry:
		*jobErr = decision.reason
		return recordAttemptTx(ctx, tx, deliveryID, job.ID, decision.reason)
	default:
		return decision.rawErr
	}
}

func (w *Worker) markSent(ctx context.Context, job *river.Job[mailenqueue.Args], deliveryID string, r Receipt) error {
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), persistTimeout)
	defer cancel()
	return w.withTx(persistCtx, func(tx pgx.Tx) error {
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
		if err := w.withTx(ctx, func(tx pgx.Tx) error { return failTx(ctx, tx, deliveryID, jobID, ErrPermanent) }); err != nil {
			return err
		}
		return river.JobCancel(ErrPermanent)
	}
	if rl, ok := errors.AsType[*RateLimitError](sendErr); ok && rl != nil {
		if err := w.withTx(ctx, func(tx pgx.Tx) error { return recordAttemptTx(ctx, tx, deliveryID, jobID, ErrRateLimited) }); err != nil {
			return err
		}
		if rl.RetryAfter > 0 {
			return river.JobSnooze(rl.RetryAfter)
		}
		return ErrRateLimited
	}
	code := safeReason(sendErr, ErrRetryable)
	if err := w.withTx(ctx, func(tx pgx.Tx) error { return recordAttemptTx(ctx, tx, deliveryID, jobID, code) }); err != nil {
		return err
	}
	return code
}

func (w *Worker) withTx(ctx context.Context, fn func(pgx.Tx) error) error {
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
	if !strict.ValidBareEmail(p.to) || (p.replyTo != "" && !strict.ValidBareEmail(p.replyTo)) {
		return Message{}, ErrRenderFailed
	}
	rendered, err := p.rendered.Normalize()
	if err != nil {
		return Message{}, ErrRenderFailed
	}
	return Message{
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

func safeReason(err error, fallback reasonError) reasonError {
	if r, ok := errors.AsType[reasonError](err); ok && r != "" {
		return r
	}
	if errors.Is(err, ErrRateLimited) {
		return ErrRateLimited
	}
	return fallback
}
