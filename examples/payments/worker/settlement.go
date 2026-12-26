package payworker

import (
	"context"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"

	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/internal/paymentstate"
	"example.com/backend/internal/platform/postgres"
)

const persistTimeout = 1500 * time.Millisecond

type settlementWrite struct {
	jobToComplete   *river.Job[payenqueue.Args]
	preSendSnapshot *dispatchSnapshot
}

func (w *Worker) settleTx(ctx context.Context, payment paymentIdentity, res ChargeResult, evidence string, write settlementWrite) error {
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), persistTimeout)
	defer cancel()
	// Reconciliation preserves the original settlement job reference.
	// River completes the reconciliation job separately.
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
		priorStatus = new(string(snapshot.status))
		dispatchCount = &snapshot.dispatchCount
	}
	tag, err := tx.Exec(ctx, `UPDATE app.payments
			SET status = @status, payment_token = NULL, provider_name = @provider_name,
				provider_charge_id = @provider_charge_id, decline_code = @decline_code,
				evidence_source = @evidence_source, outcome_event_id = @outcome_event_id,
				last_error_code = NULL, river_job_id = COALESCE(@river_job_id, river_job_id), finalized_at = @finalized_at
			WHERE payment_id = @payment_id AND `+nonFinalPaymentSQL+`
				AND (@evidence_source <> '`+EvidencePreSendRejected+`' OR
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
