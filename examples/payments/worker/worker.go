// Package payworker settles payment jobs using inquiry-before-retry behind a narrow Gateway.
package payworker

import (
	"cmp"
	"context"
	"errors"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"

	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/internal/paymentstate"
	jobs "example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/strict"
)

const (
	nonFinalPaymentSQL  = "status NOT IN ('succeeded', 'declined')"
	automaticPaymentSQL = nonFinalPaymentSQL + " AND last_error_code IS DISTINCT FROM '" + paymentstate.ReviewCode + "'"

	EvidenceProviderDirect   = "provider_direct"
	EvidenceProviderInquiry  = "provider_inquiry"
	EvidenceOperatorVerified = "operator_verified"
	EvidenceOperatorAsserted = "operator_asserted"
	EvidencePreSendRejected  = "pre_send_rejected"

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
// Worker calls it only after updating a payment row. The same transaction
// completes a settlement job when present. River completes reconciliation jobs
// separately. Returning an error rolls back settlement, and the hook may run again on retry.
type OnSettledTx func(ctx context.Context, tx pgx.Tx, o Outcome) error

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

type paymentIdentity struct {
	id, tenantID, reservationID, orderID string
}

type dispatchSnapshot struct {
	status        string
	dispatchCount int64
}

type paymentRow struct {
	paymentIdentity
	dispatchSnapshot
	currency, token string
	amountMinor     int64
	markedForReview bool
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
	if row.status == string(StatusSucceeded) || row.status == string(StatusDeclined) || row.markedForReview {
		return nil
	}
	callTimeout := cmp.Or(w.CallTimeout, defaultCallTimeout)

	// Inquiry-before-retry: once a charge may have reached the gateway, inquire before retrying Charge.
	if row.status == "uncertain" || row.status == string(StatusProcessing) {
		callCtx, cancel := context.WithTimeout(ctx, callTimeout)
		res, exists, inqErr := w.Gateway.Status(callCtx, row.id)
		cancel()
		if inqErr != nil || (!exists && row.status == string(StatusProcessing)) {
			return w.recordUnconfirmed(ctx, row.id, job.ID, inquiryAttempt)
		}
		if exists {
			return w.applyResult(ctx, job, row.paymentIdentity, res, inquiryAttempt)
		}
		// Confirmed absent at gateway: record inquiry and fall through to pre-send / Charge.
		if err := w.recordAttempt(ctx, row.id, job.ID, inquiryAttempt, ""); err != nil {
			return err
		}
	}

	// Durability barrier: mark uncertain BEFORE Charge so crashes or lost replies trigger Status inquiry on retry.
	decision, err := w.claimDispatch(ctx, row, job.ID)
	if err != nil {
		return err
	}
	switch decision {
	case dispatchExpired:
		return w.settlePreSendDecline(ctx, job, row, "expired_before_dispatch")
	case dispatchMissingToken:
		return w.settlePreSendDecline(ctx, job, row, "payment_token_missing")
	case dispatchClaimed:
		// Only the winning claim permits Charge.
	default:
		return nil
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
		return w.recordUnconfirmed(ctx, row.id, job.ID, dispatchAttempt)
	}
	return w.applyResult(ctx, job, row.paymentIdentity, res, dispatchAttempt)
}

func (w *Worker) settlePreSendDecline(ctx context.Context, job *river.Job[payenqueue.Args], row paymentRow, code string) error {
	return w.settleTx(ctx, row.paymentIdentity, ChargeResult{Status: StatusDeclined, DeclineCode: code},
		EvidencePreSendRejected, settlementWrite{jobToComplete: job, preSendSnapshot: &row.dispatchSnapshot})
}

func (w *Worker) applyResult(ctx context.Context, job *river.Job[payenqueue.Args], payment paymentIdentity, res ChargeResult, kind attemptKind) error {
	if res.Status == StatusProcessing {
		if !ValidProviderProof(res.ProviderName, res.ProviderChargeID) {
			return ErrInvalidReply
		}
		if err := w.markProcessing(ctx, payment.id, job.ID, res, kind); err != nil {
			return err
		}
		return ErrProcessing
	}
	if !validTerminal(res) {
		return ErrInvalidReply
	}
	evidence := EvidenceProviderDirect
	if kind == inquiryAttempt {
		if err := w.recordAttempt(ctx, payment.id, job.ID, kind, ""); err != nil {
			return err
		}
		evidence = EvidenceProviderInquiry
	}
	return w.settleTx(ctx, payment, res, evidence, settlementWrite{jobToComplete: job})
}

type settlementWrite struct {
	jobToComplete   *river.Job[payenqueue.Args]
	preSendSnapshot *dispatchSnapshot
}

func (w *Worker) settleTx(ctx context.Context, payment paymentIdentity, res ChargeResult, evidence string, write settlementWrite) error {
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), persistTimeout)
	defer cancel()
	// Reconciliation has no live settlement job. Keep its original diagnostic
	// reference and let River finish the repeatable scan independently.
	var settlementJobID *int64
	if write.jobToComplete != nil {
		settlementJobID = &write.jobToComplete.ID
	}
	decidedAt := time.Now().UTC()
	o := Outcome{
		EventID:          uuid.NewV7().String(),
		TenantID:         payment.tenantID,
		PaymentID:        payment.id,
		ReservationID:    payment.reservationID,
		OrderID:          payment.orderID,
		Status:           res.Status,
		ProviderName:     res.ProviderName,
		ProviderChargeID: res.ProviderChargeID,
		DeclineCode:      res.DeclineCode,
		EvidenceSource:   evidence,
		DecidedAt:        decidedAt,
	}
	return postgres.Transact(persistCtx, w.Pool, func(tx pgx.Tx) error {
		updated, err := updateSettledPayment(persistCtx, tx, o, settlementJobID, write.preSendSnapshot)
		if err != nil {
			return err
		}
		if updated {
			if err := w.OnSettledTx(persistCtx, tx, o); err != nil {
				return err
			}
		}
		if write.jobToComplete == nil {
			return nil
		}
		_, err = river.JobCompleteTx[*riverpgxv5.Driver](persistCtx, tx, write.jobToComplete)
		return err
	})
}

func updateSettledPayment(ctx context.Context, tx pgx.Tx, o Outcome, settlementJobID *int64, snapshot *dispatchSnapshot) (bool, error) {
	// NULL snapshot values cannot authorize a pre-send rejection.
	var priorStatus *string
	var dispatchCount *int64
	if snapshot != nil {
		priorStatus = &snapshot.status
		dispatchCount = &snapshot.dispatchCount
	}
	tag, err := tx.Exec(ctx, `UPDATE app.payments
			SET status = @status, payment_token = NULL, provider_name = @provider_name,
				provider_charge_id = @provider_charge_id, decline_code = @decline_code,
				evidence_source = @evidence_source, outcome_event_id = @outcome_event_id,
				last_error_code = NULL, river_job_id = COALESCE(@river_job_id, river_job_id), finalized_at = @finalized_at
			WHERE payment_id = @payment_id AND `+nonFinalPaymentSQL+`
				AND (@evidence_source <> 'pre_send_rejected' OR
					(status = @prior_status AND dispatch_count = @dispatch_count
						AND last_error_code IS DISTINCT FROM '`+paymentstate.ReviewCode+`'))`, pgx.StrictNamedArgs{
		"status":             string(o.Status),
		"provider_name":      nullableText(o.ProviderName),
		"provider_charge_id": nullableText(o.ProviderChargeID),
		"decline_code":       nullableText(o.DeclineCode),
		"evidence_source":    o.EvidenceSource,
		"outcome_event_id":   o.EventID,
		"river_job_id":       settlementJobID,
		"prior_status":       priorStatus,
		"dispatch_count":     dispatchCount,
		"finalized_at":       o.DecidedAt,
		"payment_id":         o.PaymentID,
	})
	return tag.RowsAffected() == 1, err
}

func (w *Worker) loadRow(ctx context.Context, id string) (paymentRow, bool, error) {
	r := paymentRow{id: id}
	err := w.Pool.QueryRow(ctx, `SELECT tenant_id::text, reservation_id::text, order_id::text,
		amount_minor, currency, COALESCE(payment_token, ''), status,
		dispatch_count, last_error_code IS NOT DISTINCT FROM '`+paymentstate.ReviewCode+`'
		FROM app.payments WHERE payment_id = $1`, id).Scan(
		&r.tenantID, &r.reservationID, &r.orderID, &r.amountMinor,
		&r.currency, &r.token, &r.status, &r.dispatchCount, &r.markedForReview,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return paymentRow{}, false, nil
	}
	return r, err == nil, err
}

type dispatchDecision uint8

const (
	dispatchSkipped dispatchDecision = iota
	dispatchExpired
	dispatchMissingToken
	dispatchClaimed
)

func (w *Worker) claimDispatch(ctx context.Context, row paymentRow, jobID int64) (dispatchDecision, error) {
	decision := dispatchSkipped
	err := postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error {
		var err error
		decision, err = claimDispatchTx(ctx, tx, row, jobID)
		return err
	})
	return decision, err
}

func claimDispatchTx(ctx context.Context, tx pgx.Tx, row paymentRow, jobID int64) (dispatchDecision, error) {
	// Acquire the row before consulting the wall clock. Both provider inquiry
	// and lock waits can cross pay_by. A stale claim cannot decline or charge.
	tag, err := tx.Exec(ctx, `SELECT FROM app.payments
			WHERE payment_id = $1 AND status = $2 AND dispatch_count = $3 AND `+automaticPaymentSQL+`
			FOR UPDATE`, row.id, row.status, row.dispatchCount)
	if err != nil || tag.RowsAffected() == 0 {
		return dispatchSkipped, err
	}
	if row.token == "" {
		var expired bool
		err := tx.QueryRow(ctx, "SELECT pay_by <= clock_timestamp() FROM app.payments WHERE payment_id = $1", row.id).Scan(&expired)
		if expired {
			return dispatchExpired, err
		}
		return dispatchMissingToken, err
	}
	tag, err = tx.Exec(ctx, `UPDATE app.payments
			SET status = 'uncertain', dispatch_count = dispatch_count + 1,
				uncertain_since = COALESCE(uncertain_since, clock_timestamp()), river_job_id = $2
			WHERE payment_id = $1 AND pay_by > clock_timestamp()`, row.id, jobID)
	if tag.RowsAffected() == 1 {
		return dispatchClaimed, err
	}
	return dispatchExpired, err
}

func (w *Worker) markProcessing(ctx context.Context, id string, jobID int64, res ChargeResult, kind attemptKind) error {
	return postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE app.payments
			SET status = 'processing', inquiry_count = inquiry_count + $5,
				provider_name = $2, provider_charge_id = $3,
				last_error_code = $6, river_job_id = $4
			WHERE payment_id = $1 AND `+automaticPaymentSQL,
			id, res.ProviderName, res.ProviderChargeID, jobID, kind.inquiryIncrement(), string(ErrProcessing))
		return err
	})
}

type attemptKind uint8

const (
	dispatchAttempt attemptKind = iota
	inquiryAttempt
)

func (kind attemptKind) inquiryIncrement() int64 {
	if kind == inquiryAttempt {
		return 1
	}
	return 0
}

func (w *Worker) recordUnconfirmed(ctx context.Context, id string, jobID int64, kind attemptKind) error {
	if err := w.recordAttempt(ctx, id, jobID, kind, ErrUnconfirmed); err != nil {
		return err
	}
	return ErrUnconfirmed
}

// recordAttempt preserves the previous error code when reason is empty.
func (w *Worker) recordAttempt(ctx context.Context, id string, jobID int64, kind attemptKind, reason reasonError) error {
	return postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE app.payments
			SET inquiry_count = inquiry_count + $3,
				last_error_code = COALESCE(NULLIF($4, ''), last_error_code), river_job_id = $2
			WHERE payment_id = $1 AND `+automaticPaymentSQL,
			id, jobID, kind.inquiryIncrement(), string(reason))
		return err
	})
}
