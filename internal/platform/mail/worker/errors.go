package mailworker

type reasonError string

func (e reasonError) Error() string     { return string(e) }
func (e reasonError) JobReason() string { return string(e) }

const (
	ErrRejected               reasonError = "mail_rejected"
	ErrAuthOrDomain           reasonError = "mail_auth_or_domain"
	ErrRateLimited            reasonError = "mail_rate_limited"
	ErrUnavailable            reasonError = "mail_unavailable"
	ErrUnconfirmed            reasonError = "mail_unconfirmed"
	ErrInvalidReply           reasonError = "mail_invalid_reply"
	ErrConcurrent             reasonError = "mail_concurrent"
	ErrConflict               reasonError = "mail_conflict"
	ErrRenderFailed           reasonError = "mail_render_failed"
	ErrReconciliationRequired reasonError = "mail_reconciliation_required"
	ErrRevokedAfterUncertain  reasonError = "mail_revoked_after_uncertain"
	ErrRecipientMissing       reasonError = "mail_recipient_missing"
	ErrSourceUnavailable      reasonError = "mail_source_unavailable"
)

type OutcomeKind int

const (
	OutcomeRejectedPermanent OutcomeKind = iota + 1
	OutcomeRetryableConfig
	OutcomeRateLimited
	OutcomeUnavailable
	OutcomeConcurrent
	OutcomeConflict
	OutcomeUnconfirmed
	OutcomeInvalidReply
)

var sendReasons = map[OutcomeKind]reasonError{
	OutcomeRejectedPermanent: ErrRejected,
	OutcomeRetryableConfig:   ErrAuthOrDomain,
	OutcomeRateLimited:       ErrRateLimited,
	OutcomeUnavailable:       ErrUnavailable,
	OutcomeConcurrent:        ErrConcurrent,
	OutcomeConflict:          ErrConflict,
	OutcomeUnconfirmed:       ErrUnconfirmed,
	OutcomeInvalidReply:      ErrInvalidReply,
}

type SendError struct {
	Kind OutcomeKind
}

func (e *SendError) reason() reasonError {
	if e != nil {
		if reason, ok := sendReasons[e.Kind]; ok {
			return reason
		}
	}
	return ErrUnconfirmed
}

func (e *SendError) Error() string { return e.reason().Error() }

func (e *SendError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.reason()
}

func ReportErrorCode(stored string) string {
	for _, reason := range sendReasons {
		if reason.Error() == stored {
			return stored
		}
	}
	switch reasonError(stored) {
	case ErrRenderFailed, ErrReconciliationRequired, ErrRevokedAfterUncertain, ErrRecipientMissing, ErrSourceUnavailable:
		return stored
	default:
		return "mail_unknown"
	}
}
