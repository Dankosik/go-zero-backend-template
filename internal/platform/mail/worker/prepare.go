package mailworker

import (
	"cmp"
	"errors"

	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/mail/internal/reason"
	mailtemplate "example.com/backend/internal/platform/mail/template"
)

type Delivery struct {
	ID              string
	SourceID        string
	TemplateName    string
	TemplateVersion int64
}

type preparedKind uint8

const (
	preparedCancel preparedKind = iota + 1
	preparedReady
	preparedRetry
)

type Prepared struct {
	kind         preparedKind
	to           string
	replyTo      string
	rendered     mailtemplate.Rendered
	cancelReason string
	retryErr     error
}

func Ready(to string, rendered mailtemplate.Rendered) Prepared {
	return Prepared{
		kind:     preparedReady,
		to:       to,
		rendered: rendered,
	}
}

func (p Prepared) WithReplyTo(replyTo string) Prepared {
	p.replyTo = replyTo
	return p
}

func Cancel(reason string) Prepared { return Prepared{kind: preparedCancel, cancelReason: reason} }

func Retry(err error) Prepared {
	return Prepared{kind: preparedRetry, retryErr: cmp.Or[error](err, mail.ErrRetryable)}
}

func (p Prepared) IsReady() (to string, rendered mailtemplate.Rendered, ok bool) {
	if p.kind != preparedReady {
		return "", mailtemplate.Rendered{}, false
	}
	return p.to, p.rendered, true
}

func (p Prepared) CancelReason() (reason string, ok bool) {
	if p.kind != preparedCancel {
		return "", false
	}
	return p.cancelReason, true
}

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
)

type prepDecision struct {
	action       prepAction
	cancelReason string
	reason       reason.Error
}

func classifyPrepared(prep Prepared, prepErr error) (prepDecision, error) {
	if prepErr != nil {
		if errors.Is(prepErr, mailtemplate.ErrUnknown) || errors.Is(prepErr, mailtemplate.ErrInvalid) {
			return prepDecision{action: prepFailRender}, nil
		}
		return prepDecision{}, prepErr
	}
	switch prep.kind {
	case preparedRetry:
		return prepDecision{action: prepRecordRetry, reason: safeReason(prep.retryErr, mail.ErrRetryable)}, nil
	case preparedReady:
		return prepDecision{action: prepProceed}, nil
	case preparedCancel:
		return prepDecision{action: prepCancel, cancelReason: prep.cancelReason}, nil
	default:
		return prepDecision{}, mail.ErrRetryable
	}
}
