package mailrecover

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river/rivertype"

	jobenqueue "example.com/backend/internal/platform/jobs/enqueue"
	jobrepair "example.com/backend/internal/platform/jobs/repair"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	mailtemplate "example.com/backend/internal/platform/mail/template"
	mailworker "example.com/backend/internal/platform/mail/worker"
)

type recoveryTx struct {
	tx         pgx.Tx
	state      deliveryState
	approval   Approval
	handler    Handler
	verified   VerifiedMessage
	settleWait time.Duration
}

type actionOutcome struct {
	verificationMode string
	replacementID    string
}

func (r *recoveryTx) replayAcceptedDelivery() (Report, bool, error) {
	d := r.state.delivery
	a := r.approval
	if a.Action != ActionConfirmAccepted || d.status != statusAccepted {
		return Report{}, false, nil
	}
	if d.providerMsgID != "" && d.providerMsgID == a.ProviderMessageID &&
		(d.providerName == "" || d.providerName == a.ProviderName) &&
		(!a.RequireProviderCheck || (d.dedupeScope != "" && d.dedupeScope == r.verified.DedupeScope)) {
		report := r.state.report()
		report.AlreadyApplied = true
		return report, true, nil
	}
	return Report{}, false, ErrConflict
}

func (r *recoveryTx) applyAction(ctx context.Context) (actionOutcome, error) {
	switch r.approval.Action {
	case ActionRetry:
		return actionOutcome{verificationMode: VerificationNone}, r.applyRetry(ctx)
	case ActionRetryIdempotent:
		return actionOutcome{verificationMode: VerificationNone}, r.applyRetryIdempotent(ctx)
	case ActionConfirmAccepted:
		mode, err := r.applyConfirmAccepted(ctx)
		return actionOutcome{verificationMode: mode}, err
	case ActionDispose:
		return actionOutcome{verificationMode: VerificationNone}, r.applyDispose(ctx)
	case ActionReissue:
		replacementID, err := r.applyReissue(ctx)
		return actionOutcome{verificationMode: VerificationNone, replacementID: replacementID}, err
	default:
		return actionOutcome{}, ErrDenied
	}
}

func (r *recoveryTx) checkRetryBase(statusOK bool) error {
	d := r.state.delivery
	prior := r.state.prior
	if prior.hasDispose || prior.hasReissue {
		return ErrConflict
	}
	if prior.hasConfirm || !statusOK {
		return ErrIneligible
	}
	if r.state.primary == nil || !retryableJobState(r.state.primary.state) {
		return ErrIneligible
	}
	if hasConflictingSiblingJob(r.state.jobs, r.state.primary.id) {
		return ErrConflict
	}
	if err := checkDispatchSettled(d, r.settleWait); err != nil {
		return err
	}
	if prior.operatorRetries >= r.approval.Budget || !d.dbNow.Before(d.delivery.SendBy) {
		return ErrIneligible
	}
	return nil
}

func (r *recoveryTx) applyRetry(ctx context.Context) error {
	d := r.state.delivery
	if err := r.checkRetryBase(d.status.isPreDispatch() && !d.hadUncertain()); err != nil {
		return err
	}
	if _, err := verifyEligible(ctx, r.tx, d.delivery, r.handler); err != nil {
		return err
	}
	return retryRiverJob(ctx, r.tx, r.state.primary)
}

func (r *recoveryTx) applyRetryIdempotent(ctx context.Context) error {
	d := r.state.delivery
	if err := r.checkRetryBase(d.status.isInFlightUncertain()); err != nil {
		return err
	}
	effectiveUncertain, ok := d.effectiveUncertain()
	if !ok {
		return ErrIneligible
	}
	window := r.handler.Transport.IdempotencyWindow()
	if window <= 0 || d.dbNow.Sub(effectiveUncertain) >= window {
		return ErrIneligible
	}
	currentScope := r.handler.Transport.DedupeScope()
	if d.dedupeScope == "" || currentScope == "" || d.dedupeScope != currentScope {
		return ErrIneligible
	}
	req, err := verifyEligible(ctx, r.tx, d.delivery, r.handler)
	if err != nil {
		return err
	}
	outbound, err := r.handler.Transport.Prepare(req)
	var zeroHash [sha256.Size]byte
	if err != nil || outbound.Send == nil || outbound.RequestSHA256 == zeroHash {
		return ErrIneligible
	}
	if len(d.requestSHA256) != sha256.Size || !bytes.Equal(d.requestSHA256, outbound.RequestSHA256[:]) {
		return ErrIneligible
	}
	if d.status == statusDispatching {
		if _, err := r.tx.Exec(ctx, `UPDATE app.mail_deliveries
			SET status = 'uncertain',
				active_attempt_id = NULL,
				uncertain_since = COALESCE(uncertain_since, last_attempted_at, first_attempted_at, clock_timestamp()),
				last_error_code = COALESCE(last_error_code, $2)
			WHERE delivery_id = $1`, d.delivery.ID, mailworker.ErrUnconfirmed.Error()); err != nil {
			return mapWriteError(err)
		}
	}
	return retryRiverJob(ctx, r.tx, r.state.primary)
}

func (r *recoveryTx) applyConfirmAccepted(ctx context.Context) (string, error) {
	d := r.state.delivery
	a := r.approval
	if !d.status.isUncertain() {
		return VerificationNone, ErrIneligible
	}
	mode := VerificationOperatorAsserted
	var acceptedAt *time.Time
	if a.RequireProviderCheck {
		if d.dedupeScope == "" || d.dedupeScope != r.verified.DedupeScope {
			return VerificationNone, ErrIneligible
		}
		mode = VerificationProviderRetrieved
		if !r.verified.AcceptedAt.IsZero() {
			acceptedAt = new(r.verified.AcceptedAt.UTC())
		}
	}
	tag, err := r.tx.Exec(ctx, `UPDATE app.mail_deliveries
		SET status = 'accepted',
			active_attempt_id = NULL,
			provider_name = $2,
			provider_message_id = $3,
			provider_replayed = COALESCE(provider_replayed, false),
			last_error_code = NULL,
			accepted_at = COALESCE($4::timestamptz, clock_timestamp()),
			finalized_at = COALESCE(finalized_at, clock_timestamp())
		WHERE delivery_id = $1`,
		d.delivery.ID, a.ProviderName, a.ProviderMessageID, acceptedAt)
	if err != nil {
		return VerificationNone, mapWriteError(err)
	}
	if tag.RowsAffected() != 1 {
		return VerificationNone, ErrIneligible
	}
	if err := cancelOpenJobs(ctx, r.tx, r.state.jobs); err != nil {
		return VerificationNone, err
	}
	return mode, nil
}

func (r *recoveryTx) applyDispose(ctx context.Context) error {
	d := r.state.delivery
	if r.state.prior.hasDispose || r.state.prior.hasReissue {
		return ErrConflict
	}
	if d.status.isTerminalClosed() {
		return ErrIneligible
	}
	if err := checkDispatchSettled(d, r.settleWait); err != nil {
		return err
	}
	return r.closeDelivery(ctx, "operator_disposed")
}

func (r *recoveryTx) applyReissue(ctx context.Context) (string, error) {
	d := r.state.delivery
	a := r.approval
	if r.state.prior.hasDispose || r.state.prior.hasReissue {
		return "", ErrConflict
	}
	if d.status == statusAccepted {
		return "", ErrIneligible
	}
	if d.hadUncertain() && !a.RiskAcknowledged {
		return "", ErrDenied
	}
	if err := checkDispatchSettled(d, r.settleWait); err != nil {
		return "", err
	}
	if d.status.isPreDispatch() && d.dbNow.Before(d.delivery.SendBy) {
		return "", ErrIneligible
	}
	if !a.ReissueSendBy.After(d.dbNow) {
		return "", ErrIneligible
	}
	newVer := d.delivery.TemplateVersion
	if a.ReissueTemplateVer > 0 {
		if a.ReissueTemplateVer < d.delivery.TemplateVersion {
			return "", ErrIneligible
		}
		newVer = a.ReissueTemplateVer
	}
	candidate := d.delivery
	candidate.TemplateVersion = newVer
	candidate.SendBy = a.ReissueSendBy.UTC()
	if _, err := verifyEligible(ctx, r.tx, candidate, r.handler); err != nil {
		return "", err
	}
	if err := r.closeDelivery(ctx, "expired"); err != nil {
		return "", err
	}
	inserter, err := jobenqueue.NewInserter()
	if err != nil {
		return "", ErrUnavailable
	}
	newDeliveryID, inserted, err := mailenqueue.RecordTx(ctx, r.tx, inserter, mailenqueue.Spec{
		DeliveryKey:     "reissue:" + a.ID,
		SourceKind:      d.delivery.SourceKind,
		SourceID:        d.delivery.SourceID,
		TemplateName:    d.delivery.TemplateName,
		TemplateVersion: newVer,
		SendBy:          a.ReissueSendBy.UTC(),
	})
	if err != nil {
		return "", mapWriteError(err)
	}
	if !inserted || newDeliveryID == "" {
		return "", ErrConflict
	}
	return newDeliveryID, nil
}

func (r *recoveryTx) closeDelivery(ctx context.Context, cancelReason string) error {
	d := r.state.delivery
	switch d.status {
	case statusPending, statusRetryable:
		if d.uncertainSince != nil {
			return ErrIneligible
		}
		if _, err := r.tx.Exec(ctx, `UPDATE app.mail_deliveries
			SET status = 'cancelled',
				active_attempt_id = NULL,
				cancel_reason = $2,
				last_error_code = NULL,
				finalized_at = clock_timestamp()
			WHERE delivery_id = $1`, d.delivery.ID, cancelReason); err != nil {
			return mapWriteError(err)
		}
	case statusUncertain, statusDispatching:
		if _, err := r.tx.Exec(ctx, `UPDATE app.mail_deliveries
			SET status = 'needs_reconciliation',
				active_attempt_id = NULL,
				uncertain_since = COALESCE(uncertain_since, last_attempted_at, first_attempted_at, clock_timestamp()),
				last_error_code = COALESCE(last_error_code, $2),
				finalized_at = COALESCE(finalized_at, clock_timestamp())
			WHERE delivery_id = $1`, d.delivery.ID, mailworker.ErrReconciliationRequired.Error()); err != nil {
			return mapWriteError(err)
		}
	case statusCancelled, statusFailedPermanent, statusNeedsReconciliation:
	default:
		return ErrIneligible
	}
	return cancelOpenJobs(ctx, r.tx, r.state.jobs)
}

func checkDispatchSettled(d deliveryRow, settleWait time.Duration) error {
	if d.status != statusDispatching {
		return nil
	}
	if d.lastAttemptedAt == nil || d.dbNow.Sub(*d.lastAttemptedAt) < settleWait {
		return ErrRunning
	}
	return nil
}

func verifyEligible(ctx context.Context, tx pgx.Tx, d mailworker.Delivery, h Handler) (mailworker.ProviderRequest, error) {
	prepared, err := h.Prepare(ctx, tx, d)
	if err != nil {
		if errors.Is(err, ErrConflict) {
			return mailworker.ProviderRequest{}, ErrConflict
		}
		if errors.Is(err, mailtemplate.ErrUnknown) || errors.Is(err, mailtemplate.ErrInvalid) {
			return mailworker.ProviderRequest{}, ErrIneligible
		}
		return mailworker.ProviderRequest{}, ErrUnavailable
	}
	if prepared.RetryErr != nil || !prepared.Eligible {
		return mailworker.ProviderRequest{}, ErrIneligible
	}
	req, err := mailworker.BuildRequest(d, prepared)
	if err != nil {
		return mailworker.ProviderRequest{}, ErrIneligible
	}
	return req, nil
}

func hasConflictingSiblingJob(jobs []jobRow, primaryID int64) bool {
	for _, j := range jobs {
		if j.id == primaryID {
			continue
		}
		switch j.state {
		case rivertype.JobStateAvailable, rivertype.JobStateRetryable, rivertype.JobStateScheduled,
			rivertype.JobStatePending, rivertype.JobStateRunning, rivertype.JobStateCompleted:
			return true
		case rivertype.JobStateCancelled, rivertype.JobStateDiscarded:
		}
	}
	return false
}

func retryRiverJob(ctx context.Context, tx pgx.Tx, primary *jobRow) error {
	client, err := jobenqueue.NewInserter()
	if err != nil {
		return ErrUnavailable
	}
	_, err = jobrepair.RetryTx(ctx, tx, client, jobrepair.Target{
		ID:      primary.id,
		Kind:    mailenqueue.Kind,
		Queue:   mailenqueue.Queue,
		Attempt: primary.attempt,
	})
	switch {
	case err == nil:
		return nil
	case errors.Is(err, jobrepair.ErrRunning):
		return ErrRunning
	case errors.Is(err, jobrepair.ErrNotFound), errors.Is(err, jobrepair.ErrMismatch):
		return ErrIneligible
	default:
		return ErrUnavailable
	}
}

func cancelOpenJobs(ctx context.Context, tx pgx.Tx, jobs []jobRow) error {
	var open []int64
	for _, j := range jobs {
		switch j.state {
		case rivertype.JobStateAvailable, rivertype.JobStateRetryable, rivertype.JobStateScheduled, rivertype.JobStatePending:
			open = append(open, j.id)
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
