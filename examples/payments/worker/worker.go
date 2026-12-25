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
	StatusPending    ChargeStatus = "pending"
	StatusProcessing ChargeStatus = "processing"
	StatusSucceeded  ChargeStatus = "succeeded"
	StatusDeclined   ChargeStatus = "declined"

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
	DefaultSoftStop    = 6 * time.Second
	DefaultDrain       = 8 * time.Second
)

// ChargeRequest describes a single idempotent charge attempt sent to Gateway.
type ChargeRequest struct {
	IdempotencyKey string
	PaymentID      string
	ReservationID  string
	AmountMinor    int64
	Currency       string
	PaymentToken   string
}

// ChargeResult reports a gateway charge or status-inquiry outcome.
type ChargeResult struct {
	Status           ChargeStatus
	ProviderName     string
	ProviderChargeID string
	DeclineCode      string
}

// Gateway is the payment-provider boundary used by Worker.
// Status lets Worker inquire by IdempotencyKey before ever retrying an uncertain Charge.
type Gateway interface {
	Charge(ctx context.Context, req ChargeRequest) (ChargeResult, error)
	Status(ctx context.Context, idempotencyKey string) (ChargeResult, error)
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

// OnSettledTx persists facts and optional outbox events inside the settlement transaction.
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
	var provName, provCharge, declineCode *string
	if o.ProviderName != "" {
		provName = new(o.ProviderName)
	}
	if o.ProviderChargeID != "" {
		provCharge = new(o.ProviderChargeID)
	}
	if o.DeclineCode != "" {
		declineCode = new(o.DeclineCode)
	}
	_, err := tx.Exec(ctx, `INSERT INTO app.payment_facts
		(event_id, payment_id, tenant_id, reservation_id, order_id, outcome,
		 provider_name, provider_charge_id, decline_code, evidence_source, decided_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)`,
		o.EventID, o.PaymentID, o.TenantID, o.ReservationID, o.OrderID, string(o.Status),
		provName, provCharge, declineCode, o.EvidenceSource, o.DecidedAt.UTC())
	return err
}

// Worker processes payment_settle_v1 jobs with inquiry-before-retry and atomic OnSettledTx.
type Worker struct {
	river.WorkerDefaults[payenqueue.Args]
	Pool        *pgxpool.Pool
	Gateway     Gateway
	OnSettledTx OnSettledTx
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
		return river.JobCancel(payenqueue.ErrRejected)
	}
	row, found, err := w.loadRow(ctx, job.Args.PaymentID)
	if err != nil {
		return err
	}
	if !found {
		return river.JobCancel(payenqueue.ErrRejected)
	}
	if row.status == string(StatusSucceeded) || row.status == string(StatusDeclined) {
		return nil
	}
	callTimeout := cmp.Or(w.CallTimeout, defaultCallTimeout)

	// Inquiry-before-retry: once a charge may have reached the gateway, inquire before retrying Charge.
	if row.status == "uncertain" || row.status == string(StatusProcessing) {
		callCtx, cancel := context.WithTimeout(ctx, callTimeout)
		res, inqErr := w.Gateway.Status(callCtx, row.id)
		cancel()
		if inqErr != nil {
			if err := w.recordError(ctx, row.id, job.ID, true, string(payenqueue.ErrUnconfirmed)); err != nil {
				return err
			}
			return payenqueue.ErrUnconfirmed
		}
		if res.Status != StatusPending {
			return w.applyResult(ctx, job, row, res, EvidenceProviderInquiry, true)
		}
		// Confirmed absent at gateway: record inquiry and fall through to pre-send / Charge.
		if err := w.recordError(ctx, row.id, job.ID, true, ""); err != nil {
			return err
		}
	}

	if row.expired {
		return w.settleTx(ctx, job, row, ChargeResult{Status: StatusDeclined, DeclineCode: "expired_before_dispatch"}, EvidencePreSendRejected)
	}
	if row.token == "" {
		return w.settleTx(ctx, job, row, ChargeResult{Status: StatusDeclined, DeclineCode: "payment_token_missing"}, EvidencePreSendRejected)
	}

	// Durability barrier: mark uncertain BEFORE Charge so crashes or lost replies trigger Status inquiry on retry.
	if err := w.markDispatching(ctx, row.id, job.ID); err != nil {
		return err
	}
	callCtx, cancel := context.WithTimeout(ctx, callTimeout)
	res, chargeErr := w.Gateway.Charge(callCtx, ChargeRequest{
		IdempotencyKey: row.id,
		PaymentID:      row.id,
		ReservationID:  row.reservationID,
		AmountMinor:    row.amountMinor,
		Currency:       row.currency,
		PaymentToken:   row.token,
	})
	cancel()
	if chargeErr != nil {
		if err := w.recordError(ctx, row.id, job.ID, false, string(payenqueue.ErrUnconfirmed)); err != nil {
			return err
		}
		return payenqueue.ErrUnconfirmed
	}
	return w.applyResult(ctx, job, row, res, EvidenceProviderDirect, false)
}

func (w *Worker) applyResult(ctx context.Context, job *river.Job[payenqueue.Args], row paymentRow, res ChargeResult, evidence string, inquired bool) error {
	switch res.Status {
	case StatusSucceeded:
		if !ValidProviderName(res.ProviderName) || !strict.CleanBounded(res.ProviderChargeID, MaxProviderChargeIDBytes) {
			return payenqueue.ErrInvalidReply
		}
		if inquired {
			if err := w.recordError(ctx, row.id, job.ID, true, ""); err != nil {
				return err
			}
		}
		return w.settleTx(ctx, job, row, res, evidence)
	case StatusDeclined:
		if !ValidProviderName(res.ProviderName) || !strict.CleanBounded(res.ProviderChargeID, MaxProviderChargeIDBytes) ||
			!strict.CleanBounded(res.DeclineCode, MaxDeclineCodeBytes) {
			return payenqueue.ErrInvalidReply
		}
		if inquired {
			if err := w.recordError(ctx, row.id, job.ID, true, ""); err != nil {
				return err
			}
		}
		return w.settleTx(ctx, job, row, res, evidence)
	case StatusProcessing:
		if !ValidProviderName(res.ProviderName) || !strict.CleanBounded(res.ProviderChargeID, MaxProviderChargeIDBytes) {
			return payenqueue.ErrInvalidReply
		}
		if err := w.markProcessing(ctx, row.id, job.ID, res, inquired); err != nil {
			return err
		}
		return payenqueue.ErrProcessing
	default:
		return payenqueue.ErrInvalidReply
	}
}

func (w *Worker) settleTx(ctx context.Context, job *river.Job[payenqueue.Args], row paymentRow, res ChargeResult, evidence string) error {
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), persistTimeout)
	defer cancel()
	decidedAt := time.Now().UTC()
	eventID := uuid.NewV7().String()
	return w.withTx(persistCtx, func(tx pgx.Tx) error {
		var provName, provCharge, declineCode *string
		if res.ProviderName != "" {
			provName = new(res.ProviderName)
		}
		if res.ProviderChargeID != "" {
			provCharge = new(res.ProviderChargeID)
		}
		if res.DeclineCode != "" {
			declineCode = new(res.DeclineCode)
		}
		tag, err := tx.Exec(persistCtx, `UPDATE app.payments
			SET status = $2, payment_token = NULL, provider_name = $3, provider_charge_id = $4,
				decline_code = $5, evidence_source = $6, outcome_event_id = $7,
				last_error_code = NULL, river_job_id = $8, finalized_at = $9
			WHERE payment_id = $1 AND status NOT IN ('succeeded', 'declined')`,
			row.id, string(res.Status), provName, provCharge, declineCode,
			evidence, eventID, job.ID, decidedAt)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 1 {
			if err := w.OnSettledTx(persistCtx, tx, Outcome{
				EventID:          eventID,
				TenantID:         row.tenantID,
				PaymentID:        row.id,
				ReservationID:    row.reservationID,
				OrderID:          row.orderID,
				Status:           res.Status,
				ProviderName:     res.ProviderName,
				ProviderChargeID: res.ProviderChargeID,
				DeclineCode:      res.DeclineCode,
				EvidenceSource:   evidence,
				DecidedAt:        decidedAt,
			}); err != nil {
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
	return w.withTx(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE app.payments
			SET status = 'uncertain', dispatch_count = dispatch_count + 1,
				uncertain_since = COALESCE(uncertain_since, now()), river_job_id = $2
			WHERE payment_id = $1 AND status NOT IN ('succeeded', 'declined')`, id, jobID)
		return err
	})
}

func (w *Worker) markProcessing(ctx context.Context, id string, jobID int64, res ChargeResult, inquired bool) error {
	inc := int64(0)
	if inquired {
		inc = 1
	}
	return w.withTx(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE app.payments
			SET status = 'processing', inquiry_count = inquiry_count + $5,
				provider_name = $2, provider_charge_id = $3,
				last_error_code = 'payment_processing', river_job_id = $4
			WHERE payment_id = $1 AND status NOT IN ('succeeded', 'declined')`,
			id, res.ProviderName, res.ProviderChargeID, jobID, inc)
		return err
	})
}

func (w *Worker) recordError(ctx context.Context, id string, jobID int64, inquired bool, code string) error {
	inc := int64(0)
	if inquired {
		inc = 1
	}
	return w.withTx(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE app.payments
			SET inquiry_count = inquiry_count + $3,
				last_error_code = COALESCE(NULLIF($4, ''), last_error_code), river_job_id = $2
			WHERE payment_id = $1 AND status NOT IN ('succeeded', 'declined')`,
			id, jobID, inc, code)
		return err
	})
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

// DemoGateway is a deterministic in-process Gateway for standalone example binaries.
// Real products replace this with their payment SDK adapter implementing Gateway.
type DemoGateway struct{}

// Charge approves tokens unless prefixed with "tok_decline_".
func (DemoGateway) Charge(_ context.Context, req ChargeRequest) (ChargeResult, error) {
	if strings.HasPrefix(req.PaymentToken, "tok_decline_") {
		return ChargeResult{
			Status:           StatusDeclined,
			ProviderName:     "demo",
			ProviderChargeID: "chg_" + req.PaymentID,
			DeclineCode:      "card_declined",
		}, nil
	}
	return ChargeResult{
		Status:           StatusSucceeded,
		ProviderName:     "demo",
		ProviderChargeID: "chg_" + req.PaymentID,
	}, nil
}

// Status reports pending for unknown charges in the stateless demo gateway.
func (DemoGateway) Status(_ context.Context, _ string) (ChargeResult, error) {
	return ChargeResult{Status: StatusPending}, nil
}
