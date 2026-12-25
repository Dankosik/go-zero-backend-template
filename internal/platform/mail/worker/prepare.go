package mailworker

import (
	"cmp"
	"errors"
	"time"

	mailtemplate "example.com/backend/internal/platform/mail/template"
)

// Delivery is the durable delivery intent loaded from app.mail_deliveries.
type Delivery struct {
	ID              string
	DeliveryKey     string
	SourceKind      string
	SourceID        string
	TemplateName    string
	TemplateVersion int64
	SendBy          time.Time
}

type preparedKind uint8

const (
	preparedCancel preparedKind = iota
	preparedReady
	preparedRetry
)

// Prepared holds the mutually exclusive business eligibility decision and rendered email content.
// Construct values via Ready, Cancel, or Retry. Its zero value cancels delivery without a reason.
type Prepared struct {
	kind         preparedKind
	to           string
	replyTo      string
	rendered     mailtemplate.Rendered
	cancelReason string
	retryErr     error
}

// Ready builds an eligible Prepared email from a rendered template.
func Ready(to string, rendered mailtemplate.Rendered) Prepared {
	return Prepared{
		kind:     preparedReady,
		to:       to,
		rendered: rendered,
	}
}

// WithReplyTo returns a copy of p with an optional per-message Reply-To override.
func (p Prepared) WithReplyTo(replyTo string) Prepared {
	p.replyTo = replyTo
	return p
}

// Cancel marks a delivery ineligible so the worker finalizes it as cancelled.
func Cancel(reason string) Prepared { return Prepared{kind: preparedCancel, cancelReason: reason} }

// Retry defers delivery when source data is transiently incomplete or unavailable.
// Return this decision with a nil callback error to record an attempt in either preparation mode.
func Retry(err error) Prepared {
	return Prepared{kind: preparedRetry, retryErr: cmp.Or[error](err, ErrRetryable)}
}

// IsReady reports whether p is eligible for sending and returns its recipient and rendered content.
func (p Prepared) IsReady() (to string, rendered mailtemplate.Rendered, ok bool) {
	if p.kind != preparedReady {
		return "", mailtemplate.Rendered{}, false
	}
	return p.to, p.rendered, true
}

// CancelReason reports whether p cancels delivery and returns its optional reason code.
func (p Prepared) CancelReason() (reason string, ok bool) {
	if p.kind != preparedCancel {
		return "", false
	}
	return p.cancelReason, true
}

// RetryErr returns the retryable error when p defers delivery, or nil otherwise.
func (p Prepared) RetryErr() error {
	if p.kind != preparedRetry {
		return nil
	}
	return p.retryErr
}

type prepAction uint8

const (
	prepProceed prepAction = iota
	prepCancel
	prepFailRender
	prepRecordRetry
	prepReturnErr
)

type prepDecision struct {
	action       prepAction
	prepared     Prepared
	cancelReason string
	reason       reasonError
	rawErr       error
}

type prepResult struct {
	prepared Prepared
	done     bool
	jobErr   error
}

func classifyPrepared(prep Prepared, prepErr error, remote bool) prepDecision {
	if prepErr != nil {
		if errors.Is(prepErr, mailtemplate.ErrUnknown) || errors.Is(prepErr, mailtemplate.ErrInvalid) {
			return prepDecision{action: prepFailRender, reason: ErrRenderFailed}
		}
		if !remote {
			return prepDecision{action: prepReturnErr, rawErr: prepErr}
		}
		return prepDecision{action: prepRecordRetry, reason: safeReason(prepErr, ErrSourceUnavailable)}
	}
	switch prep.kind {
	case preparedRetry:
		return prepDecision{action: prepRecordRetry, reason: safeReason(prep.retryErr, ErrRetryable)}
	case preparedReady:
		return prepDecision{action: prepProceed, prepared: prep}
	default:
		return prepDecision{action: prepCancel, cancelReason: prep.cancelReason}
	}
}
