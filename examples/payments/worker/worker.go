// Package payworker settles payment jobs using inquiry-before-retry behind a narrow Gateway.
package payworker

import (
	"cmp"
	"context"
	"errors"
	"strings"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"

	payenqueue "example.com/backend/examples/payments/enqueue"
	jobs "example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/strict"
)

// ChargeStatus represents a payment gateway settlement state.
type ChargeStatus string

const (
	StatusProcessing ChargeStatus = "processing"
	StatusSucceeded  ChargeStatus = "succeeded"
	StatusDeclined   ChargeStatus = "declined"

	nonFinalPaymentSQL = "status NOT IN ('succeeded', 'declined')"

	EvidenceProviderDirect   = "provider_direct"
	EvidenceProviderInquiry  = "provider_inquiry"
	EvidenceOperatorVerified = "operator_verified"
	EvidenceOperatorAsserted = "operator_asserted"
	EvidencePreSendRejected  = "pre_send_rejected"

	MaxProviderNameBytes     = 64
	MaxProviderChargeIDBytes = 256
	MaxDeclineCodeBytes      = 64

	defaultCallTimeout = 5 * time.Second
	maxCallTimeout     = 7 * time.Second
	persistTimeout     = 1500 * time.Millisecond
)

type reasonError string

func (e reasonError) Error() string     { return string(e) }
func (e reasonError) JobReason() string { return string(e) }

const (
	ErrRejected     reasonError = "payment_rejected"
	ErrUnconfirmed  reasonError = "payment_unconfirmed"
	ErrInvalidReply reasonError = "payment_invalid_reply"
	ErrProcessing   reasonError = "payment_processing"
)

// ChargeRequest describes a single idempotent charge attempt sent to Gateway.
type ChargeRequest struct {
	PaymentID     string
	ReservationID string
	AmountMinor   int64
	Currency      string
	PaymentToken  string
}

// ChargeResult reports a gateway charge or status-inquiry outcome.
//
// Required fields by Status:
//   - StatusSucceeded, StatusProcessing: non-empty valid ProviderName and ProviderChargeID.
//   - StatusDeclined: non-empty valid ProviderName, ProviderChargeID, and DeclineCode.
type ChargeResult struct {
	Status           ChargeStatus
	ProviderName     string
	ProviderChargeID string
	DeclineCode      string
}

// Gateway is the payment-provider boundary used by Worker.
// Charge uses PaymentID as its stable idempotency key. Worker queries Status
// with the same PaymentID before retrying an uncertain Charge.
// Return a confirmed decline as a ChargeResult with a nil error.
// A call error means the attempt is unconfirmed.
// Status must return found == false, err == nil only when the gateway confirms no charge
// exists for paymentID (making it safe to issue Charge); uncertain or unreachable
// inquiries must return a non-nil err.
type Gateway interface {
	Charge(ctx context.Context, req ChargeRequest) (ChargeResult, error)
	Status(ctx context.Context, paymentID string) (res ChargeResult, found bool, err error)
}

// Outcome is passed to OnSettledTx inside the atomic settlement transaction.
type Outcome struct {
	EventID          string
	TenantID         string
	PaymentID        string
	ReservationID    string
	OrderID          string
	Status           ChargeStatus
	ProviderName     string
	ProviderChargeID string
	DeclineCode      string
	EvidenceSource   string
	DecidedAt        time.Time
}

// OnSettledTx persists facts and optional outbox events in the supplied transaction.
// Worker calls it after updating one payment row and before completing the River job.
// Returning an error rolls back settlement. The hook may run again on retry.
type OnSettledTx func(ctx context.Context, tx pgx.Tx, o Outcome) error

// ValidProviderName checks that a provider identifier is non-empty, printable, and bounded.
func ValidProviderName(name string) bool {
	return strict.CleanBounded(name, MaxProviderNameBytes) && !strings.ContainsAny(name, " |")
}

// CheckAccess verifies pool holds worker privileges on app.payments.
func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if pool == nil {
		return jobs.ErrAccess
	}
	var ok bool
	err := pool.QueryRow(ctx, `SELECT has_table_privilege('app.payments', 'SELECT')
		AND (SELECT bool_and(has_column_privilege('app.payments', col, 'UPDATE'))
			FROM unnest(ARRAY['payment_token','status','dispatch_count','inquiry_count',
				'uncertain_since','provider_name','provider_charge_id','decline_code',
				'evidence_source','outcome_event_id','last_error_code','river_job_id','finalized_at']) AS col)`).Scan(&ok)
	if err != nil || !ok {
		return jobs.ErrAccess
	}
	return nil
}

// CheckFactAccess verifies pool holds worker privileges on app.payment_facts.
func CheckFactAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if pool == nil {
		return jobs.ErrAccess
	}
	var ok bool
	err := pool.QueryRow(ctx, `SELECT has_table_privilege('app.payment_facts', 'SELECT')
		AND has_table_privilege('app.payment_facts', 'INSERT')`).Scan(&ok)
	if err != nil || !ok {
		return jobs.ErrAccess
	}
	return nil
}

// RecordFactTx writes the immutable settlement fact row in the settlement transaction.
func RecordFactTx(ctx context.Context, tx pgx.Tx, o Outcome) error {
	_, err := tx.Exec(ctx, `INSERT INTO app.payment_facts
		(event_id, payment_id, tenant_id, reservation_id, order_id, outcome,
		 provider_name, provider_charge_id, decline_code, evidence_source, decided_at)
		VALUES (@event_id, @payment_id, @tenant_id, @reservation_id, @order_id, @outcome,
			@provider_name, @provider_charge_id, @decline_code, @evidence_source, @decided_at)`, pgx.StrictNamedArgs{
		"event_id":           o.EventID,
		"payment_id":         o.PaymentID,
		"tenant_id":          o.TenantID,
		"reservation_id":     o.ReservationID,
		"order_id":           o.OrderID,
		"outcome":            string(o.Status),
		"provider_name":      nullableText(o.ProviderName),
		"provider_charge_id": nullableText(o.ProviderChargeID),
		"decline_code":       nullableText(o.DeclineCode),
		"evidence_source":    o.EvidenceSource,
		"decided_at":         o.DecidedAt.UTC(),
	})
	return err
}

func nullableText(s string) *string {
	if s == "" {
		return nil
	}
	return new(s)
}

// Worker processes payment_settle_v1 jobs with inquiry-before-retry and atomic OnSettledTx.
type Worker struct {
	river.WorkerDefaults[payenqueue.Args]
	Pool        *pgxpool.Pool
	Gateway     Gateway
	OnSettledTx OnSettledTx
	// CallTimeout bounds each gateway call separately within its parent context.
	// Zero uses the default timeout.
	CallTimeout time.Duration
}

// ValidateWorker verifies Worker wiring before River registration.
func (w *Worker) ValidateWorker() error {
	if w == nil || w.Pool == nil || w.Gateway == nil || w.OnSettledTx == nil ||
		w.CallTimeout < 0 || w.CallTimeout > maxCallTimeout {
		return jobs.ErrRegistry
	}
	return nil
}

type paymentRow struct {
	id, tenantID, reservationID, orderID, currency, token, status string
	amountMinor                                                   int64
	expired                                                       bool
}

// Work executes one settlement attempt using inquiry-before-retry on uncertain/processing rows.
func (w *Worker) Work(ctx context.Context, job *river.Job[payenqueue.Args]) error {
	if w.ValidateWorker() != nil {
		return jobs.ErrRegistry
	}
	if !strict.ValidUUID(job.Args.PaymentID) {
		return river.JobCancel(ErrRejected)
	}
	row, found, err := w.loadRow(ctx, job.Args.PaymentID)
	if err != nil {
		return err
	}
	if !found {
		return river.JobCancel(ErrRejected)
	}
	if row.status == string(StatusSucceeded) || row.status == string(StatusDeclined) {
		return nil
	}
	callTimeout := cmp.Or(w.CallTimeout, defaultCallTimeout)

	// Inquiry-before-retry: once a charge may have reached the gateway, inquire before retrying Charge.
	if row.status == "uncertain" || row.status == string(StatusProcessing) {
		callCtx, cancel := context.WithTimeout(ctx, callTimeout)
		res, exists, inqErr := w.Gateway.Status(callCtx, row.id)
		cancel()
		if inqErr != nil {
			if err := w.recordAttempt(ctx, row.id, job.ID, inquiryAttempt, ErrUnconfirmed); err != nil {
				return err
			}
			return ErrUnconfirmed
		}
		if exists {
			return w.applyResult(ctx, job, row, res, EvidenceProviderInquiry)
		}
		// Confirmed absent at gateway: record inquiry and fall through to pre-send / Charge.
		if err := w.recordAttempt(ctx, row.id, job.ID, inquiryAttempt, ""); err != nil {
			return err
		}
	}

	if row.expired {
		return w.settleTx(ctx, job, row, preSendDecline("expired_before_dispatch"))
	}
	if row.token == "" {
		return w.settleTx(ctx, job, row, preSendDecline("payment_token_missing"))
	}

	// Durability barrier: mark uncertain BEFORE Charge so crashes or lost replies trigger Status inquiry on retry.
	if err := w.markDispatching(ctx, row.id, job.ID); err != nil {
		return err
	}
	callCtx, cancel := context.WithTimeout(ctx, callTimeout)
	res, chargeErr := w.Gateway.Charge(callCtx, ChargeRequest{
		PaymentID:     row.id,
		ReservationID: row.reservationID,
		AmountMinor:   row.amountMinor,
		Currency:      row.currency,
		PaymentToken:  row.token,
	})
	cancel()
	if chargeErr != nil {
		if err := w.recordAttempt(ctx, row.id, job.ID, dispatchAttempt, ErrUnconfirmed); err != nil {
			return err
		}
		return ErrUnconfirmed
	}
	return w.applyResult(ctx, job, row, res, EvidenceProviderDirect)
}

func preSendDecline(code string) Outcome {
	return Outcome{
		Status:         StatusDeclined,
		DeclineCode:    code,
		EvidenceSource: EvidencePreSendRejected,
	}
}

func (w *Worker) applyResult(ctx context.Context, job *river.Job[payenqueue.Args], row paymentRow, res ChargeResult, evidence string) error {
	if !ValidProviderName(res.ProviderName) || !strict.CleanBounded(res.ProviderChargeID, MaxProviderChargeIDBytes) {
		return ErrInvalidReply
	}
	inquired := evidence == EvidenceProviderInquiry
	switch res.Status {
	case StatusSucceeded, StatusDeclined:
		if res.Status == StatusDeclined && !strict.CleanBounded(res.DeclineCode, MaxDeclineCodeBytes) {
			return ErrInvalidReply
		}
		if inquired {
			if err := w.recordAttempt(ctx, row.id, job.ID, inquiryAttempt, ""); err != nil {
				return err
			}
		}
		return w.settleTx(ctx, job, row, Outcome{
			Status:           res.Status,
			ProviderName:     res.ProviderName,
			ProviderChargeID: res.ProviderChargeID,
			DeclineCode:      res.DeclineCode,
			EvidenceSource:   evidence,
		})
	case StatusProcessing:
		if err := w.markProcessing(ctx, row.id, job.ID, res, inquired); err != nil {
			return err
		}
		return ErrProcessing
	default:
		return ErrInvalidReply
	}
}

func (w *Worker) settleTx(ctx context.Context, job *river.Job[payenqueue.Args], row paymentRow, o Outcome) error {
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), persistTimeout)
	defer cancel()
	o.DecidedAt = time.Now().UTC()
	o.EventID = uuid.NewV7().String()
	o.TenantID = row.tenantID
	o.PaymentID = row.id
	o.ReservationID = row.reservationID
	o.OrderID = row.orderID
	return postgres.Transact(persistCtx, w.Pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(persistCtx, `UPDATE app.payments
			SET status = @status, payment_token = NULL, provider_name = @provider_name,
				provider_charge_id = @provider_charge_id, decline_code = @decline_code,
				evidence_source = @evidence_source, outcome_event_id = @outcome_event_id,
				last_error_code = NULL, river_job_id = @river_job_id, finalized_at = @finalized_at
			WHERE payment_id = @payment_id AND `+nonFinalPaymentSQL, pgx.StrictNamedArgs{
			"status":             string(o.Status),
			"provider_name":      nullableText(o.ProviderName),
			"provider_charge_id": nullableText(o.ProviderChargeID),
			"decline_code":       nullableText(o.DeclineCode),
			"evidence_source":    o.EvidenceSource,
			"outcome_event_id":   o.EventID,
			"river_job_id":       job.ID,
			"finalized_at":       o.DecidedAt,
			"payment_id":         o.PaymentID,
		})
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 1 {
			if err := w.OnSettledTx(persistCtx, tx, o); err != nil {
				return err
			}
		}
		_, err = river.JobCompleteTx[*riverpgxv5.Driver](persistCtx, tx, job)
		return err
	})
}

func (w *Worker) loadRow(ctx context.Context, id string) (paymentRow, bool, error) {
	r := paymentRow{id: id}
	err := w.Pool.QueryRow(ctx, `SELECT tenant_id::text, reservation_id::text, order_id::text,
		amount_minor, currency, COALESCE(payment_token, ''), status, (now() > pay_by)
		FROM app.payments WHERE payment_id = $1`, id).Scan(
		&r.tenantID, &r.reservationID, &r.orderID, &r.amountMinor,
		&r.currency, &r.token, &r.status, &r.expired,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return paymentRow{}, false, nil
	}
	return r, err == nil, err
}

func (w *Worker) markDispatching(ctx context.Context, id string, jobID int64) error {
	return postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE app.payments
			SET status = 'uncertain', dispatch_count = dispatch_count + 1,
				uncertain_since = COALESCE(uncertain_since, now()), river_job_id = $2
			WHERE payment_id = $1 AND `+nonFinalPaymentSQL, id, jobID)
		return err
	})
}

func (w *Worker) markProcessing(ctx context.Context, id string, jobID int64, res ChargeResult, inquired bool) error {
	inc := int64(0)
	if inquired {
		inc = 1
	}
	return postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE app.payments
			SET status = 'processing', inquiry_count = inquiry_count + $5,
				provider_name = $2, provider_charge_id = $3,
				last_error_code = $6, river_job_id = $4
			WHERE payment_id = $1 AND `+nonFinalPaymentSQL,
			id, res.ProviderName, res.ProviderChargeID, jobID, inc, string(ErrProcessing))
		return err
	})
}

type attemptKind uint8

const (
	dispatchAttempt attemptKind = iota
	inquiryAttempt
)

// recordAttempt preserves the previous error code when reason is empty.
func (w *Worker) recordAttempt(ctx context.Context, id string, jobID int64, kind attemptKind, reason reasonError) error {
	inc := int64(0)
	if kind == inquiryAttempt {
		inc = 1
	}
	return postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE app.payments
			SET inquiry_count = inquiry_count + $3,
				last_error_code = COALESCE(NULLIF($4, ''), last_error_code), river_job_id = $2
			WHERE payment_id = $1 AND `+nonFinalPaymentSQL,
			id, jobID, inc, string(reason))
		return err
	})
}
