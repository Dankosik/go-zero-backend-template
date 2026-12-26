package payworker

import (
	"cmp"
	"context"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"

	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/internal/paymentstate"
	"example.com/backend/internal/platform/postgres"
)

const persistTimeout = 1500 * time.Millisecond

type settlement struct {
	pool        *pgxpool.Pool
	onSettledTx OnSettledTx
	status      func(context.Context, string) (ChargeResult, bool, error)
	callTimeout time.Duration
}

func (w *Worker) settlement() settlement {
	return settlement{
		pool: w.Pool, onSettledTx: w.OnSettledTx,
		status: w.Gateway.Status, callTimeout: cmp.Or(w.CallTimeout, defaultCallTimeout),
	}
}

func (s settlement) inquire(ctx context.Context, paymentID string) (ChargeResult, bool, error) {
	callCtx, cancel := context.WithTimeout(ctx, s.callTimeout)
	defer cancel()
	return s.status(callCtx, paymentID)
}

type settlementWrite struct {
	inquiryIncrement int64
	jobToComplete    *river.Job[payenqueue.Args]
	preSendSnapshot  *dispatchSnapshot
}

func (s settlement) settleTx(ctx context.Context, payment paymentIdentity, res ChargeResult, evidence string, write settlementWrite) error {
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), persistTimeout)
	defer cancel()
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
	var conflict bool
	err := postgres.Transact(persistCtx, s.pool, func(tx pgx.Tx) error {
		updated, err := updateSettledPayment(persistCtx, tx, o, write)
		if err != nil {
			return err
		}
		if updated {
			if err := s.onSettledTx(persistCtx, tx, o); err != nil {
				return err
			}
		} else if write.preSendSnapshot == nil {
			conflict, err = reviewConflict(persistCtx, tx, payment.id, res, write.inquiryIncrement)
			if err != nil || conflict {
				return err
			}
		}
		if write.jobToComplete == nil {
			return nil
		}
		_, err = river.JobCompleteTx[*riverpgxv5.Driver](persistCtx, tx, write.jobToComplete)
		return err
	})
	if err == nil && conflict {
		return river.JobCancel(ErrInvalidReply)
	}
	return err
}

func reviewConflict(ctx context.Context, tx pgx.Tx, id string, res ChargeResult, inquiryIncrement int64) (bool, error) {
	tag, err := tx.Exec(ctx, `UPDATE app.payments SET last_error_code = '`+paymentstate.ReviewCode+`',
			inquiry_count = inquiry_count + $4
		WHERE payment_id = $1 AND status = '`+string(paymentstate.StatusProcessing)+`'
			AND (provider_name, provider_charge_id) IS DISTINCT FROM ($2, $3)`,
		id, res.ProviderName, res.ProviderChargeID, inquiryIncrement)
	return tag.RowsAffected() == 1, err
}

func updateSettledPayment(ctx context.Context, tx pgx.Tx, o Outcome, write settlementWrite) (bool, error) {
	var settlementJobID *int64
	if write.jobToComplete != nil {
		settlementJobID = &write.jobToComplete.ID
	}
	var priorStatus *string
	var dispatchCount *int64
	if snapshot := write.preSendSnapshot; snapshot != nil {
		priorStatus = new(string(snapshot.status))
		dispatchCount = &snapshot.dispatchCount
	}
	tag, err := tx.Exec(ctx, `UPDATE app.payments
			SET status = @status, payment_token = NULL, provider_name = @provider_name,
				inquiry_count = inquiry_count + @inquiry_increment,
				provider_charge_id = @provider_charge_id, decline_code = @decline_code,
				evidence_source = @evidence_source, outcome_event_id = @outcome_event_id,
				last_error_code = NULL, river_job_id = COALESCE(@river_job_id, river_job_id), finalized_at = @finalized_at
			WHERE payment_id = @payment_id AND `+nonFinalPaymentSQL+`
				AND (status <> '`+string(paymentstate.StatusProcessing)+`' OR
					(provider_name = @provider_name AND provider_charge_id = @provider_charge_id))
				AND (@evidence_source <> '`+EvidencePreSendRejected+`' OR
					(status = @prior_status AND dispatch_count = @dispatch_count
						AND last_error_code IS DISTINCT FROM '`+paymentstate.ReviewCode+`'))`, pgx.StrictNamedArgs{
		"status":             string(o.Status),
		"inquiry_increment":  write.inquiryIncrement,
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
