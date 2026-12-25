package payrecover

import (
	"context"
	"errors"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river/rivertype"

	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/provider"
	payworker "example.com/backend/examples/payments/worker"
	jobenqueue "example.com/backend/internal/platform/jobs/enqueue"
	jobrepair "example.com/backend/internal/platform/jobs/repair"
)

type recoveryTx struct {
	tx         pgx.Tx
	snap       paymentSnapshot
	approval   Approval
	handler    Handler
	verified   provider.VerifiedCharge
	settleWait time.Duration
}

func (r *recoveryTx) replayTerminalPayment() (Report, bool, error) {
	p := r.snap.payment
	a := r.approval
	if a.Action == ActionConfirmSucceeded && p.Status == statusSucceeded {
		if p.ProviderChargeID != "" && p.ProviderChargeID == a.ProviderChargeID &&
			(p.ProviderName == "" || p.ProviderName == a.ProviderName) &&
			(!a.RequireProviderCheck || (p.DedupeScope != "" && p.DedupeScope == r.verified.DedupeScope)) {
			rep := r.snap.report(r.handler)
			rep.AlreadyApplied = true
			return rep, true, nil
		}
		return Report{}, false, ErrConflict
	}
	if a.Action == ActionConfirmDeclined && p.Status == statusDeclined {
		if p.DeclineCode != "" && p.DeclineCode == a.DeclineCode &&
			p.ProviderName == a.ProviderName &&
			p.ProviderChargeID == a.ProviderChargeID &&
			(!a.RequireProviderCheck || (p.DedupeScope != "" && p.DedupeScope == r.verified.DedupeScope)) {
			rep := r.snap.report(r.handler)
			rep.AlreadyApplied = true
			return rep, true, nil
		}
		return Report{}, false, ErrConflict
	}
	return Report{}, false, nil
}

func (r *recoveryTx) applyAction(ctx context.Context) (string, error) {
	switch r.approval.Action {
	case ActionRequeueInquiry:
		return VerificationNone, r.applyRequeueInquiry(ctx)
	case ActionRetryPreDispatch:
		return VerificationNone, r.applyRetryPreDispatch(ctx)
	case ActionConfirmSucceeded:
		return r.applyConfirm(ctx, provider.StatusSucceeded)
	case ActionConfirmDeclined:
		return r.applyConfirm(ctx, provider.StatusDeclined)
	default:
		return "", ErrDenied
	}
}

func (r *recoveryTx) applyRequeueInquiry(ctx context.Context) error {
	p := r.snap.payment
	if !p.hadUncertain() && p.Status != statusProcessing {
		return ErrIneligible
	}
	if r.snap.primary == nil || !requeueableJobState(r.snap.primary.State) {
		return ErrIneligible
	}
	if hasConflictingSiblingJob(r.snap.jobs, r.snap.primary.ID) {
		return ErrConflict
	}
	if err := checkDispatchSettled(p, r.settleWait); err != nil {
		return err
	}
	if r.snap.prior.operatorRequeues >= r.approval.Budget {
		return ErrIneligible
	}
	if p.ProviderChargeID == "" {
		if r.handler.Provider == nil {
			return ErrIneligible
		}
		caps := r.handler.Provider.Capabilities()
		if !caps.LookupByReference || p.DedupeScope == "" || p.DedupeScope != caps.DedupeScope {
			return ErrIneligible
		}
	} else if r.handler.Provider != nil && p.DedupeScope != "" {
		if p.DedupeScope != payworker.EffectiveScope(r.handler.Provider.Capabilities()) {
			return ErrIneligible
		}
	}
	nextStatus := statusUncertain
	if p.ProviderChargeID != "" {
		nextStatus = statusProcessing
	}
	if _, err := r.tx.Exec(ctx, `UPDATE app.payments
		SET status = $2,
			active_attempt_id = NULL,
			uncertain_since = CASE WHEN $2 = 'uncertain' THEN COALESCE(uncertain_since, last_dispatched_at, first_dispatched_at, clock_timestamp()) ELSE uncertain_since END,
			not_found_since = NULL,
			finalized_at = NULL
		WHERE payment_id = $1`, p.paymentID, string(nextStatus)); err != nil {
		return mapWriteError(err)
	}
	retried, err := retryRiverJob(ctx, r.tx, r.snap.primary)
	if err != nil {
		return err
	}
	tag, err := r.tx.Exec(ctx, `UPDATE app.river_job SET max_attempts = $2 WHERE id = $1 AND attempt = $3`, retried.ID, retried.Attempt+1, retried.Attempt)
	if err != nil {
		return mapWriteError(err)
	}
	if tag.RowsAffected() != 1 {
		return ErrIneligible
	}
	return nil
}

func (r *recoveryTx) applyRetryPreDispatch(ctx context.Context) error {
	p := r.snap.payment
	if !p.Status.isPreDispatch() || p.hadUncertain() {
		return ErrIneligible
	}
	if r.snap.primary == nil || !requeueableJobState(r.snap.primary.State) {
		return ErrIneligible
	}
	if hasConflictingSiblingJob(r.snap.jobs, r.snap.primary.ID) {
		return ErrConflict
	}
	expiredRetry := p.Status == statusRetryable && p.DispatchCount > 0 && p.ProviderChargeID == ""
	if r.snap.prior.operatorRequeues >= r.approval.Budget || (!p.DBNow.Before(p.PayBy) && !expiredRetry) {
		return ErrIneligible
	}
	_, err := retryRiverJob(ctx, r.tx, r.snap.primary)
	return err
}

func (r *recoveryTx) applyConfirm(ctx context.Context, targetStatus provider.ChargeStatus) (string, error) {
	p := r.snap.payment
	a := r.approval
	if targetStatus == provider.StatusSucceeded {
		if !p.Status.isPostDispatch() {
			return VerificationNone, ErrIneligible
		}
	} else {
		if (!p.Status.isPostDispatch() && !p.Status.isPreDispatch()) || (p.Status.isPreDispatch() && a.RequireProviderCheck) {
			return VerificationNone, ErrIneligible
		}
	}
	if err := checkDispatchSettled(p, r.settleWait); err != nil {
		return VerificationNone, err
	}
	if p.ProviderChargeID != "" && a.ProviderChargeID != "" && p.ProviderChargeID != a.ProviderChargeID {
		return VerificationNone, ErrConflict
	}
	if p.ProviderName != "" && a.ProviderName != "" && p.ProviderName != a.ProviderName {
		return VerificationNone, ErrConflict
	}
	mode, evidenceSource, err := confirmationEvidence(p, a, r.verified)
	if err != nil {
		return VerificationNone, err
	}
	eventID := uuid.NewV7()
	var (
		resolvedProvName   string
		resolvedProvCharge string
		decidedAt          time.Time
	)
	err = r.tx.QueryRow(ctx, `UPDATE app.payments
		SET status = $2,
			payment_token = NULL,
			active_attempt_id = NULL,
			provider_name = COALESCE(NULLIF($3::text, ''), provider_name),
			provider_charge_id = COALESCE(NULLIF($4::text, ''), provider_charge_id),
			decline_code = NULLIF($5::text, ''),
			evidence_source = $6,
			outcome_event_id = $7,
			last_error_code = NULL,
			finalized_at = clock_timestamp()
		WHERE payment_id = $1
		RETURNING COALESCE(provider_name, ''), COALESCE(provider_charge_id, ''), finalized_at`,
		p.paymentID, string(targetStatus), a.ProviderName, a.ProviderChargeID, a.DeclineCode, evidenceSource, eventID,
	).Scan(&resolvedProvName, &resolvedProvCharge, &decidedAt)
	if err != nil {
		return VerificationNone, mapWriteError(err)
	}
	if r.handler.OnSettledTx != nil {
		if err := r.handler.OnSettledTx(ctx, r.tx, payworker.Outcome{
			EventID:          eventID.String(),
			TenantID:         p.TenantID,
			PaymentID:        p.paymentID,
			ReservationID:    p.ReservationID,
			OrderID:          p.OrderID,
			Status:           targetStatus,
			ProviderName:     resolvedProvName,
			ProviderChargeID: resolvedProvCharge,
			DeclineCode:      a.DeclineCode,
			EvidenceSource:   evidenceSource,
			DecidedAt:        decidedAt.UTC(),
		}); err != nil {
			return VerificationNone, ErrUnavailable
		}
	}
	if err := cancelOpenJobs(ctx, r.tx, r.snap.jobs); err != nil {
		return VerificationNone, err
	}
	return mode, nil
}

func confirmationEvidence(p paymentRow, a Approval, verified provider.VerifiedCharge) (verificationMode, evidenceSource string, err error) {
	if !a.RequireProviderCheck {
		if a.Action == ActionConfirmDeclined && p.Status.isPreDispatch() &&
			p.DispatchCount == 0 && p.UncertainSince == nil && p.ProviderChargeID == "" &&
			a.ProviderChargeID == "" && a.ProviderName == "" {
			return VerificationOperatorAsserted, payworker.EvidenceOperatorAsserted, nil
		}
		return "", "", ErrIneligible
	}
	if verified.ByReference && (p.ProviderChargeID == "" || p.ProviderChargeID != verified.ProviderChargeID) {
		return "", "", ErrIneligible
	}
	if p.DedupeScope == "" || p.DedupeScope != verified.DedupeScope ||
		verified.AmountMinor != p.AmountMinor || verified.Currency != p.Currency {
		return "", "", ErrIneligible
	}
	return VerificationProviderRetrieved, payworker.EvidenceOperatorVerified, nil
}

func checkDispatchSettled(p paymentRow, settleWait time.Duration) error {
	if !p.Status.isUncertain() {
		return nil
	}
	if p.Status == statusDispatching && p.LastDispatchedAt == nil {
		return ErrRunning
	}
	if p.LastDispatchedAt != nil && p.DBNow.Sub(*p.LastDispatchedAt) < settleWait {
		return ErrRunning
	}
	return nil
}

func hasConflictingSiblingJob(jobs []jobRow, primaryID int64) bool {
	for _, j := range jobs {
		if j.ID == primaryID {
			continue
		}
		switch j.State {
		case rivertype.JobStateAvailable, rivertype.JobStateRetryable, rivertype.JobStateScheduled,
			rivertype.JobStatePending, rivertype.JobStateRunning, rivertype.JobStateCompleted:
			return true
		case rivertype.JobStateCancelled, rivertype.JobStateDiscarded:
		}
	}
	return false
}

func retryRiverJob(ctx context.Context, tx pgx.Tx, primary *jobRow) (*rivertype.JobRow, error) {
	client, err := jobenqueue.NewInserter()
	if err != nil {
		return nil, ErrUnavailable
	}
	retried, err := jobrepair.RetryTx(ctx, tx, client, jobrepair.Target{
		ID:      primary.ID,
		Kind:    payenqueue.Kind,
		Queue:   payenqueue.Queue,
		Attempt: primary.Attempt,
	})
	switch {
	case err == nil:
		return retried, nil
	case errors.Is(err, jobrepair.ErrRunning):
		return nil, ErrRunning
	case errors.Is(err, jobrepair.ErrNotFound), errors.Is(err, jobrepair.ErrMismatch):
		return nil, ErrIneligible
	default:
		return nil, ErrUnavailable
	}
}

func cancelOpenJobs(ctx context.Context, tx pgx.Tx, jobs []jobRow) error {
	var open []int64
	for _, j := range jobs {
		switch j.State {
		case rivertype.JobStateAvailable, rivertype.JobStateRetryable, rivertype.JobStateScheduled, rivertype.JobStatePending:
			open = append(open, j.ID)
		case rivertype.JobStateRunning:
			return ErrRunning
		case rivertype.JobStateCancelled, rivertype.JobStateCompleted, rivertype.JobStateDiscarded:
		}
	}
	if len(open) == 0 {
		return nil
	}
	client, err := jobenqueue.NewInserter()
	if err != nil {
		return ErrUnavailable
	}
	for _, id := range open {
		cancelled, err := client.JobCancelTx(ctx, tx, id)
		if errors.Is(err, rivertype.ErrNotFound) {
			continue
		}
		if err != nil {
			return ErrUnavailable
		}
		if cancelled.State == rivertype.JobStateRunning {
			return ErrRunning
		}
	}
	return nil
}
