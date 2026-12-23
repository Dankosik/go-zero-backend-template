package payenqueue

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/runtime/strict"
)

const (
	Kind  = "payment_settle_v1"
	Queue = "payments"

	AccessSQL = enqueue.InsertAccess + `
	AND (SELECT bool_and(has_column_privilege('app.payments', col, 'INSERT'))
		FROM unnest(ARRAY['payment_id','tenant_id','principal_id','reservation_id','order_id',
			'amount_minor','currency','payment_token','pay_by']) AS col)
	AND (SELECT bool_and(has_column_privilege('app.payments', col, 'SELECT'))
		FROM unnest(ARRAY['payment_id','tenant_id','principal_id','reservation_id','order_id',
			'amount_minor','currency','pay_by','status','decline_code','created_at','finalized_at']) AS col)`
)

type reasonError string

func (e reasonError) Error() string     { return string(e) }
func (e reasonError) JobReason() string { return string(e) }

const (
	ErrRejected               reasonError = "payment_rejected"
	ErrAuthOrConfig           reasonError = "payment_auth_or_config"
	ErrRateLimited            reasonError = "payment_rate_limited"
	ErrProviderUnavailable    reasonError = "payment_provider_unavailable"
	ErrUnconfirmed            reasonError = "payment_unconfirmed"
	ErrInvalidReply           reasonError = "payment_invalid_reply"
	ErrConcurrent             reasonError = "payment_concurrent"
	ErrConflict               reasonError = "payment_conflict"
	ErrProcessing             reasonError = "payment_processing"
	ErrNotFound               reasonError = "payment_not_found"
	ErrInFlight               reasonError = "payment_in_flight"
	ErrDeclined               reasonError = "payment_declined"
	ErrReconciliationRequired reasonError = "payment_reconciliation_required"
	ErrSourceUnavailable      reasonError = "payment_source_unavailable"
)

var (
	ErrInvalid                  = errors.New("payment_spec_invalid")
	ErrReservationPaymentExists = errors.New("payment_exists_for_reservation")
)

type Args struct {
	PaymentID string `json:"payment_id"`
}

func (Args) Kind() string { return Kind }

type Spec struct {
	PaymentID     string
	TenantID      string
	PrincipalID   string
	ReservationID string
	OrderID       string
	AmountMinor   int64
	Currency      string
	PaymentToken  string
	PayBy         time.Time
}

func (s Spec) Validate() error {
	if s.PaymentID != "" && !strict.ValidUUID(s.PaymentID) {
		return ErrInvalid
	}
	if !strict.ValidUUID(s.TenantID) || !strict.ValidUUID(s.PrincipalID) || !strict.ValidUUID(s.ReservationID) {
		return ErrInvalid
	}
	if !strict.ValidUUID(s.OrderID) {
		return ErrInvalid
	}
	if s.AmountMinor <= 0 || !ValidCurrency(s.Currency) {
		return ErrInvalid
	}
	if s.PaymentToken != "" && !ValidPaymentToken(s.PaymentToken) {
		return ErrInvalid
	}
	if s.PayBy.IsZero() {
		return ErrInvalid
	}
	return nil
}

func StartTx(ctx context.Context, tx pgx.Tx, client *river.Client[pgx.Tx], spec Spec) (string, error) {
	if tx == nil || client == nil {
		return "", ErrInvalid
	}
	if err := spec.Validate(); err != nil {
		return "", err
	}
	paymentID := spec.PaymentID
	if paymentID == "" {
		id, err := uuid.NewV7()
		if err != nil {
			return "", err
		}
		paymentID = id.String()
	}
	var tokenArg *string
	if spec.PaymentToken != "" {
		tokenArg = new(spec.PaymentToken)
	}
	_, err := tx.Exec(ctx, `INSERT INTO app.payments
		(payment_id, tenant_id, principal_id, reservation_id, order_id, amount_minor, currency, payment_token, pay_by)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`,
		paymentID, spec.TenantID, spec.PrincipalID, spec.ReservationID, spec.OrderID,
		spec.AmountMinor, spec.Currency, tokenArg, spec.PayBy.UTC())
	if err != nil {
		if pg, ok := errors.AsType[*pgconn.PgError](err); ok && pg.Code == pgerrcode.UniqueViolation &&
			(pg.ConstraintName == "payments_reservation_unique_idx" || pg.ConstraintName == "payments_active_reservation_idx") {
			return "", ErrReservationPaymentExists
		}
		return "", err
	}
	if _, err := client.InsertTx(ctx, tx, Args{PaymentID: paymentID}, &river.InsertOpts{Queue: Queue}); err != nil {
		return "", err
	}
	return paymentID, nil
}

func ValidCurrency(s string) bool {
	if len(s) != 3 {
		return false
	}
	for i := range 3 {
		if s[i] < 'A' || s[i] > 'Z' {
			return false
		}
	}
	return true
}

func ValidPaymentToken(s string) bool {
	return strict.CleanBounded(s, 256)
}
