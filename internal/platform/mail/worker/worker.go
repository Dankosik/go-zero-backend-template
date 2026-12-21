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
	"unicode/utf8"

	"example.com/backend/internal/platform/jobs"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	mailtemplate "example.com/backend/internal/platform/mail/template"
	"example.com/backend/internal/platform/postgres"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const (
	defaultSendTimeout = 5 * time.Second
	maxSendTimeout     = 7 * time.Second
	DefaultSoftStop    = 6 * time.Second
	DefaultDrain       = 8 * time.Second
	DefaultShutdown    = 10 * time.Second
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

func RequestHash(req ProviderRequest) [32]byte {
	data, _ := json.Marshal(req)
	return sha256.Sum256(data)
}

type SendResult struct {
	ProviderName      string
	ProviderMessageID string
	Replayed          bool
}

type Transport interface {
	Send(ctx context.Context, req ProviderRequest) (SendResult, error)
	IdempotencyWindow() time.Duration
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

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	var ok bool
	err := pool.QueryRow(ctx, `SELECT has_table_privilege('app.mail_deliveries', 'SELECT')
		AND (SELECT bool_and(has_column_privilege('app.mail_deliveries', col, 'UPDATE'))
			FROM unnest(ARRAY['status','request_sha256','active_attempt_id','attempt_count',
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
	Pool        *pgxpool.Pool
	Transport   Transport
	Prepare     func(ctx context.Context, tx pgx.Tx, d Delivery) (Prepared, error)
	SendTimeout time.Duration
}

func (w *Worker) ValidateWorker() error {
	if w == nil || w.Pool == nil || w.Transport == nil || w.Prepare == nil {
		return jobs.ErrRegistry
	}
	if w.SendTimeout < 0 || w.SendTimeout > maxSendTimeout {
		return jobs.ErrRegistry
	}
	return nil
}

type claimResult struct {
	done      bool
	attemptID uuid.UUID
	req       ProviderRequest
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
	claim, err := w.beginAttempt(ctx, job, deliveryID)
	if err != nil || claim.done {
		return err
	}
	timeout := w.SendTimeout
	if timeout == 0 {
		timeout = defaultSendTimeout
	}
	sendCtx, cancel := context.WithTimeout(ctx, timeout)
	res, sendErr := w.Transport.Send(sendCtx, claim.req)
	cancel()
	return w.finishAttempt(ctx, job, deliveryID, claim.attemptID, res, sendErr)
}

func (w *Worker) beginAttempt(ctx context.Context, job *river.Job[mailenqueue.Args], deliveryID uuid.UUID) (claimResult, error) {
	tx, err := w.Pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return claimResult{}, preSendError(ctx, err)
	}
	defer func() { _ = postgres.Rollback(ctx, tx) }()

	var (
		d              Delivery
		status         string
		savedHash      []byte
		firstAttempted *time.Time
		lastAttempted  *time.Time
		uncertainSince *time.Time
		dbNow          time.Time
	)
	d.ID = deliveryID.String()
	err = tx.QueryRow(ctx, `SELECT delivery_key, source_kind, source_id::text, template_name,
			template_version, send_by, status, request_sha256, first_attempted_at,
			last_attempted_at, uncertain_since, statement_timestamp()
		FROM app.mail_deliveries
		WHERE delivery_id = $1
		FOR UPDATE`, deliveryID).Scan(
		&d.DeliveryKey, &d.SourceKind, &d.SourceID, &d.TemplateName,
		&d.TemplateVersion, &d.SendBy, &status, &savedHash, &firstAttempted,
		&lastAttempted, &uncertainSince, &dbNow,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return claimResult{}, river.JobCancel(jobs.ErrMailRejected)
	}
	if err != nil {
		return claimResult{}, preSendError(ctx, err)
	}

	switch status {
	case "accepted", "cancelled":
		if err := completeAndCommit(ctx, tx, job); err != nil {
			return claimResult{}, preSendError(ctx, err)
		}
		return claimResult{done: true}, nil
	case "failed_permanent":
		return claimResult{}, river.JobCancel(jobs.ErrMailRejected)
	case "needs_reconciliation":
		return claimResult{}, river.JobCancel(jobs.ErrMailReconciliationRequired)
	}

	hadUncertain := status == "uncertain" || status == "dispatching"
	var effectiveUncertain time.Time
	if hadUncertain {
		switch {
		case uncertainSince != nil:
			effectiveUncertain = *uncertainSince
		case lastAttempted != nil:
			effectiveUncertain = *lastAttempted
		case firstAttempted != nil:
			effectiveUncertain = *firstAttempted
		default:
			effectiveUncertain = dbNow
		}
	}

	if !dbNow.Before(d.SendBy) {
		if !hadUncertain {
			if err := cancelAndComplete(ctx, tx, job, deliveryID, "expired"); err != nil {
				return claimResult{}, preSendError(ctx, err)
			}
			return claimResult{done: true}, nil
		}
		if err := markNeedsReconciliation(ctx, tx, deliveryID, job.ID, effectiveUncertain, jobs.ErrMailReconciliationRequired); err != nil {
			return claimResult{}, preSendError(ctx, err)
		}
		return claimResult{}, river.JobCancel(jobs.ErrMailReconciliationRequired)
	}

	if hadUncertain {
		window := w.Transport.IdempotencyWindow()
		if window <= 0 || dbNow.Sub(effectiveUncertain) >= window {
			if err := markNeedsReconciliation(ctx, tx, deliveryID, job.ID, effectiveUncertain, jobs.ErrMailReconciliationRequired); err != nil {
				return claimResult{}, preSendError(ctx, err)
			}
			return claimResult{}, river.JobCancel(jobs.ErrMailReconciliationRequired)
		}
	}

	prepared, err := w.Prepare(ctx, tx, d)
	if err != nil {
		if errors.Is(err, mailtemplate.ErrUnknown) || errors.Is(err, mailtemplate.ErrInvalid) {
			if hadUncertain {
				if err := markNeedsReconciliation(ctx, tx, deliveryID, job.ID, effectiveUncertain, jobs.ErrMailRenderFailed); err != nil {
					return claimResult{}, preSendError(ctx, err)
				}
			} else {
				if err := markPermanentFailure(ctx, tx, deliveryID, job.ID, jobs.ErrMailRenderFailed); err != nil {
					return claimResult{}, preSendError(ctx, err)
				}
			}
			return claimResult{}, river.JobCancel(jobs.ErrMailRenderFailed)
		}
		return claimResult{}, preSendError(ctx, err)
	}

	if !prepared.Eligible {
		reason := strings.TrimSpace(prepared.CancelReason)
		if reason == "" {
			reason = "ineligible"
		}
		if !hadUncertain {
			if err := cancelAndComplete(ctx, tx, job, deliveryID, reason); err != nil {
				return claimResult{}, preSendError(ctx, err)
			}
			return claimResult{done: true}, nil
		}
		if err := markNeedsReconciliation(ctx, tx, deliveryID, job.ID, effectiveUncertain, jobs.ErrMailRevokedAfterUncertain); err != nil {
			return claimResult{}, preSendError(ctx, err)
		}
		return claimResult{}, river.JobCancel(jobs.ErrMailRevokedAfterUncertain)
	}

	req, err := buildRequest(d, prepared)
	if err != nil {
		if hadUncertain {
			if err := markNeedsReconciliation(ctx, tx, deliveryID, job.ID, effectiveUncertain, jobs.ErrMailRenderFailed); err != nil {
				return claimResult{}, preSendError(ctx, err)
			}
		} else {
			if err := markPermanentFailure(ctx, tx, deliveryID, job.ID, jobs.ErrMailRenderFailed); err != nil {
				return claimResult{}, preSendError(ctx, err)
			}
		}
		return claimResult{}, river.JobCancel(jobs.ErrMailRenderFailed)
	}

	hash := RequestHash(req)
	if len(savedHash) == sha256.Size && !bytes.Equal(savedHash, hash[:]) {
		if !hadUncertain {
			effectiveUncertain = dbNow
		}
		if err := markNeedsReconciliation(ctx, tx, deliveryID, job.ID, effectiveUncertain, jobs.ErrMailConflict); err != nil {
			return claimResult{}, preSendError(ctx, err)
		}
		return claimResult{}, river.JobCancel(jobs.ErrMailConflict)
	}

	attemptID, err := uuid.NewV7()
	if err != nil {
		return claimResult{}, err
	}
	var uncertainArg *time.Time
	if hadUncertain {
		uncertainArg = &effectiveUncertain
	}
	_, err = tx.Exec(ctx, `UPDATE app.mail_deliveries
		SET status = 'dispatching',
			request_sha256 = COALESCE(request_sha256, $2),
			active_attempt_id = $3,
			attempt_count = attempt_count + 1,
			first_attempted_at = COALESCE(first_attempted_at, statement_timestamp()),
			last_attempted_at = statement_timestamp(),
			uncertain_since = COALESCE(uncertain_since, $4),
			river_job_id = $5
		WHERE delivery_id = $1`,
		deliveryID, hash[:], attemptID, uncertainArg, job.ID)
	if err != nil {
		return claimResult{}, preSendError(ctx, err)
	}
	if err := postgres.Commit(ctx, tx); err != nil {
		return claimResult{}, preSendError(ctx, err)
	}
	return claimResult{attemptID: attemptID, req: req}, nil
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
		tag, err := tx.Exec(persistCtx, `UPDATE app.mail_deliveries
			SET status = 'accepted',
				active_attempt_id = NULL,
				provider_name = $2,
				provider_message_id = $3,
				provider_replayed = $4,
				last_error_code = NULL,
				accepted_at = statement_timestamp(),
				finalized_at = statement_timestamp()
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
			if errors.Is(err, postgres.ErrCommitUnknown) && w.confirmAccepted(job.ID, deliveryID) {
				return nil
			}
			return jobs.ErrMailUnconfirmed
		}
		return nil
	}

	kind, code := classifySendError(sendErr)
	switch kind {
	case OutcomeRejectedPermanent:
		if hadUncertain {
			_, err = tx.Exec(persistCtx, `UPDATE app.mail_deliveries
				SET status = 'needs_reconciliation',
					active_attempt_id = NULL,
					last_error_code = $2,
					finalized_at = statement_timestamp()
				WHERE delivery_id = $1 AND active_attempt_id = $3`,
				deliveryID, jobs.ErrMailReconciliationRequired.Error(), attemptID)
			if err != nil {
				return jobs.ErrMailUnconfirmed
			}
			if err := postgres.Commit(persistCtx, tx); err != nil {
				return jobs.ErrMailUnconfirmed
			}
			return river.JobCancel(jobs.ErrMailReconciliationRequired)
		}
		_, err = tx.Exec(persistCtx, `UPDATE app.mail_deliveries
			SET status = 'failed_permanent',
				active_attempt_id = NULL,
				last_error_code = $2,
				finalized_at = statement_timestamp()
			WHERE delivery_id = $1 AND active_attempt_id = $3`,
			deliveryID, code.Error(), attemptID)
		if err != nil {
			return jobs.ErrMailUnconfirmed
		}
		if err := postgres.Commit(persistCtx, tx); err != nil {
			return jobs.ErrMailUnconfirmed
		}
		return river.JobCancel(code)
	case OutcomeConflict:
		_, err = tx.Exec(persistCtx, `UPDATE app.mail_deliveries
			SET status = 'needs_reconciliation',
				active_attempt_id = NULL,
				uncertain_since = COALESCE(uncertain_since, last_attempted_at, statement_timestamp()),
				last_error_code = $2,
				finalized_at = statement_timestamp()
			WHERE delivery_id = $1 AND active_attempt_id = $3`,
			deliveryID, code.Error(), attemptID)
		if err != nil {
			return jobs.ErrMailUnconfirmed
		}
		if err := postgres.Commit(persistCtx, tx); err != nil {
			return jobs.ErrMailUnconfirmed
		}
		return river.JobCancel(code)
	case OutcomeRetryableConfig, OutcomeRateLimited, OutcomeUnavailable:
		_, err = tx.Exec(persistCtx, `UPDATE app.mail_deliveries
			SET status = CASE WHEN uncertain_since IS NOT NULL THEN 'uncertain' ELSE 'retryable' END,
				active_attempt_id = NULL,
				last_error_code = $2
			WHERE delivery_id = $1 AND active_attempt_id = $3`,
			deliveryID, code.Error(), attemptID)
		if err != nil {
			return jobs.ErrMailUnconfirmed
		}
		if err := postgres.Commit(persistCtx, tx); err != nil {
			return jobs.ErrMailUnconfirmed
		}
		return code
	default:
		if w.Transport.IdempotencyWindow() <= 0 {
			_, err = tx.Exec(persistCtx, `UPDATE app.mail_deliveries
				SET status = 'needs_reconciliation',
					active_attempt_id = NULL,
					uncertain_since = COALESCE(uncertain_since, last_attempted_at, statement_timestamp()),
					last_error_code = $2,
					finalized_at = statement_timestamp()
				WHERE delivery_id = $1 AND active_attempt_id = $3`,
				deliveryID, jobs.ErrMailReconciliationRequired.Error(), attemptID)
			if err != nil {
				return jobs.ErrMailUnconfirmed
			}
			if err := postgres.Commit(persistCtx, tx); err != nil {
				return jobs.ErrMailUnconfirmed
			}
			return river.JobCancel(jobs.ErrMailReconciliationRequired)
		}
		_, err = tx.Exec(persistCtx, `UPDATE app.mail_deliveries
			SET status = 'uncertain',
				active_attempt_id = NULL,
				uncertain_since = COALESCE(uncertain_since, last_attempted_at, statement_timestamp()),
				last_error_code = $2
			WHERE delivery_id = $1 AND active_attempt_id = $3`,
			deliveryID, code.Error(), attemptID)
		if err != nil {
			return jobs.ErrMailUnconfirmed
		}
		if err := postgres.Commit(persistCtx, tx); err != nil {
			return jobs.ErrMailUnconfirmed
		}
		return code
	}
}

func (w *Worker) confirmAccepted(jobID int64, deliveryID uuid.UUID) bool {
	confirm, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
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
			finalized_at = statement_timestamp()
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
			finalized_at = statement_timestamp()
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
			finalized_at = statement_timestamp()
		WHERE delivery_id = $1`, deliveryID, code.Error(), jobID)
	if err != nil {
		return err
	}
	return postgres.Commit(ctx, tx)
}

func buildRequest(d Delivery, p Prepared) (ProviderRequest, error) {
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
	var meta struct {
		Traceparent string `json:"traceparent"`
	}
	_ = json.Unmarshal(rawMetadata, &meta)
	tracer := otel.Tracer("mail")
	remote := parseTraceparent(meta.Traceparent)
	if !remote.IsValid() {
		return tracer.Start(ctx, "mail.send", trace.WithNewRoot())
	}
	if !retry {
		return tracer.Start(trace.ContextWithRemoteSpanContext(ctx, remote), "mail.send")
	}
	return tracer.Start(ctx, "mail.send", trace.WithNewRoot(), trace.WithLinks(trace.Link{SpanContext: remote}))
}

func parseTraceparent(s string) trace.SpanContext {
	if len(s) != 55 || !strings.HasPrefix(s, "00-") {
		return trace.SpanContext{}
	}
	ctx := propagation.TraceContext{}.Extract(context.Background(), propagation.MapCarrier{"traceparent": s})
	return trace.SpanContextFromContext(ctx)
}
