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
