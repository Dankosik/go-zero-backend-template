package payworker

import (
	"cmp"
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/internal/paymentstate"
	"example.com/backend/internal/platform/runtime/strict"
)

// ReconcileArgs requests a status inquiry for an uncertain or processing payment.
// The zero value scans for one overdue payment without a review marker or a live
// settlement job. An explicit PaymentID bypasses these scan filters so an operator
// can repeat the inquiry after provider recovery.
type ReconcileArgs struct {
	PaymentID string `json:"payment_id,omitempty"`
}

func (ReconcileArgs) Kind() string { return "payment_reconcile_v1" }

// InsertOpts routes operator inquiries to the same worker as the scan.
func (ReconcileArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: payenqueue.Queue}
}

func (w *Worker) reconcile(ctx context.Context, job *river.Job[ReconcileArgs]) error {
	id := job.Args.PaymentID
	if id != "" && !strict.ValidUUID(id) {
		return river.JobCancel(ErrRejected)
	}
	// Hand off to Payments review before I/O. Even a crash leaves a visible
	// obligation, without automatically polling the same payment forever.
	payment, err := w.claimForReview(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	callCtx, cancel := context.WithTimeout(ctx, cmp.Or(w.CallTimeout, defaultCallTimeout))
	res, found, err := w.Gateway.Status(callCtx, payment.id)
	cancel()
	if err != nil || !found {
		return river.JobCancel(ErrUnconfirmed)
	}
	if res.Status == StatusProcessing {
		return river.JobCancel(ErrProcessing)
	}
	if !validTerminal(res) {
		return river.JobCancel(ErrInvalidReply)
	}
	return w.settleTx(ctx, payment, res, EvidenceProviderInquiry, settlementWrite{})
}

func (w *Worker) claimForReview(ctx context.Context, id string) (paymentIdentity, error) {
	const reconcilableStatusesSQL = "('uncertain', 'processing')"
	var payment paymentIdentity
	err := w.Pool.QueryRow(ctx, `UPDATE app.payments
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
