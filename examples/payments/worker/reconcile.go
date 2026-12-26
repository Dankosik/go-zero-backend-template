package payworker

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/internal/paymentstate"
	"example.com/backend/internal/platform/runtime/strict"
)

type ReconcileArgs struct {
	PaymentID string `json:"payment_id,omitempty"`
}

func (ReconcileArgs) Kind() string { return "payment_reconcile_v1" }

func (ReconcileArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: payenqueue.Queue}
}

func (s settlement) reconcile(ctx context.Context, job *river.Job[ReconcileArgs]) error {
	id := job.Args.PaymentID
	if id != "" && !strict.ValidUUID(id) {
		return river.JobCancel(ErrRejected)
	}
	payment, err := s.beginReviewInquiry(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	res, found, err := s.inquire(ctx, payment.id)
	if err != nil || !found {
		return river.JobCancel(ErrUnconfirmed)
	}
	if validProcessing(res) {
		if err := s.markProcessing(ctx, payment.id, res, reviewInquiryWrite()); err != nil {
			return err
		}
		return river.JobCancel(ErrProcessing)
	}
	if !validTerminal(res) {
		return river.JobCancel(ErrInvalidReply)
	}
	return s.settleTx(ctx, payment, res, reviewInquiryWrite())
}

func (s settlement) beginReviewInquiry(ctx context.Context, id string) (paymentIdentity, error) {
	const reconcilableStatusesSQL = "('" + string(paymentstate.StatusUncertain) + "', '" + string(paymentstate.StatusProcessing) + "')"
	var payment paymentIdentity
	err := s.pool.QueryRow(ctx, `UPDATE app.payments
		SET last_error_code = '`+paymentstate.ReviewCode+`', inquiry_count = inquiry_count + 1
		WHERE status IN `+reconcilableStatusesSQL+` AND payment_id = COALESCE($1::uuid, (
			SELECT p.payment_id FROM app.payments p
			WHERE p.status IN `+reconcilableStatusesSQL+` AND p.pay_by <= now()
				AND p.last_error_code IS DISTINCT FROM '`+paymentstate.ReviewCode+`'
				AND NOT EXISTS (SELECT FROM app.river_job j WHERE j.id = p.river_job_id
					AND j.state NOT IN ('discarded', 'cancelled', 'completed'))
			ORDER BY p.created_at, p.payment_id LIMIT 1 FOR UPDATE SKIP LOCKED
		))
		RETURNING payment_id::text, tenant_id::text, reservation_id::text, order_id::text`,
		nullableText(id)).Scan(&payment.id, &payment.tenantID, &payment.reservationID, &payment.orderID)
	return payment, err
}
