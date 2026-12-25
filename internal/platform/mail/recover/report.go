package mailrecover

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"

	mailtemplate "example.com/backend/internal/platform/mail/template"
	mailworker "example.com/backend/internal/platform/mail/worker"
)

func (s deliveryState) report() Report {
	d := s.delivery
	r := Report{
		DeliveryID:            d.delivery.ID,
		DeliveryKey:           d.delivery.DeliveryKey,
		SourceKind:            d.delivery.SourceKind,
		SourceID:              d.delivery.SourceID,
		TemplateName:          d.delivery.TemplateName,
		TemplateVersion:       d.delivery.TemplateVersion,
		SendBy:                d.delivery.SendBy,
		Status:                string(d.status),
		DedupeScope:           d.dedupeScope,
		AttemptCount:          d.attemptCount,
		FirstAttemptedAt:      d.firstAttemptedAt,
		LastAttemptedAt:       d.lastAttemptedAt,
		UncertainSince:        d.uncertainSince,
		HadUncertain:          d.hadUncertain(),
		WithinSendWindow:      d.dbNow.Before(d.delivery.SendBy),
		ProviderName:          d.providerName,
		ProviderMessageID:     d.providerMsgID,
		ProviderReplayed:      d.providerReplayed,
		CancelReason:          d.cancelReason,
		JobState:              JobStateMissing,
		JobCount:              len(s.jobs),
		OperatorRetries:       s.prior.operatorRetries,
		Closed:                d.status.isTerminalClosed() || s.prior.hasDispose || s.prior.hasReissue,
		ReplacementDeliveryID: s.prior.replacementDelID,
		DuplicateRisk:         d.status == statusAccepted && s.prior.hasReissue,
		Decisions:             s.prior.records,
	}
	if d.lastErrorCode != "" {
		r.LastErrorCode = mailworker.ReportErrorCode(d.lastErrorCode)
	}
	if d.riverJobID != nil {
		r.RiverJobID = *d.riverJobID
	}
	if s.primary != nil {
		r.RiverJobID = s.primary.id
		r.JobState = string(s.primary.state)
		r.JobAttempt = s.primary.attempt
		r.JobMaxAttempts = s.primary.maxAttempts
		r.OpRef = s.primary.opRef()
	}
	return r
}

func populateDiagnostics(ctx context.Context, tx pgx.Tx, d deliveryRow, h Handler, r *Report) {
	if h.Transport != nil {
		currentScope := h.Transport.DedupeScope()
		if d.hadUncertain() {
			r.ScopeMatches = new(d.dedupeScope != "" && currentScope != "" && d.dedupeScope == currentScope)
		} else if d.dedupeScope != "" && currentScope != "" {
			r.ScopeMatches = new(d.dedupeScope == currentScope)
		}
		if effective, ok := d.effectiveUncertain(); ok && d.hadUncertain() {
			window := h.Transport.IdempotencyWindow()
			r.WithinDedupeWindow = new(window > 0 && d.dbNow.Sub(effective) < window)
		}
	}
	if h.Prepare == nil {
		return
	}
	prepared, err := h.Prepare(ctx, tx, d.delivery)
	if err != nil {
		r.Eligible = new(false)
		if errors.Is(err, mailtemplate.ErrUnknown) || errors.Is(err, mailtemplate.ErrInvalid) {
			r.EligibilityReason = mailworker.ErrRenderFailed.Error()
		} else {
			r.EligibilityReason = mailworker.ErrUnavailable.Error()
		}
		return
	}
	if prepared.RetryErr != nil {
		r.Eligible = new(false)
		if errors.Is(prepared.RetryErr, mailworker.ErrRecipientMissing) {
			r.EligibilityReason = mailworker.ErrRecipientMissing.Error()
		} else {
			r.EligibilityReason = mailworker.ErrUnavailable.Error()
		}
		return
	}
	if !prepared.Eligible {
		r.Eligible = new(false)
		r.EligibilityReason = cmp.Or(strings.TrimSpace(prepared.CancelReason), "ineligible")
		return
	}
	req, err := mailworker.BuildRequest(d.delivery, prepared)
	if err != nil {
		r.Eligible = new(false)
		r.EligibilityReason = mailworker.ErrRenderFailed.Error()
		return
	}
	r.Eligible = new(true)
	if h.Transport != nil && len(d.requestSHA256) == sha256.Size {
		outbound, err := h.Transport.Prepare(req)
		if err == nil {
			r.HashMatches = new(bytes.Equal(d.requestSHA256, outbound.RequestSHA256[:]))
		}
	}
}
