package enqueue

import "errors"

var (
	ErrConfig                     = errors.New("worker_config_invalid")
	ErrRegistry                   = errors.New("job_registry_invalid")
	ErrAccess                     = errors.New("job_access_check_failed")
	ErrMailRejected               = errors.New("mail_rejected")
	ErrMailAuthOrDomain           = errors.New("mail_auth_or_domain")
	ErrMailRateLimited            = errors.New("mail_rate_limited")
	ErrMailUnavailable            = errors.New("mail_unavailable")
	ErrMailUnconfirmed            = errors.New("mail_unconfirmed")
	ErrMailInvalidReply           = errors.New("mail_invalid_reply")
	ErrMailConcurrent             = errors.New("mail_concurrent")
	ErrMailConflict               = errors.New("mail_conflict")
	ErrMailRenderFailed           = errors.New("mail_render_failed")
	ErrMailReconciliationRequired = errors.New("mail_reconciliation_required")
	ErrMailRevokedAfterUncertain  = errors.New("mail_revoked_after_uncertain")
	ErrMailRecipientMissing       = errors.New("mail_recipient_missing")
	ErrMailSourceUnavailable      = errors.New("mail_source_unavailable")
)
