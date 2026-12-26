package mailworker

import "example.com/backend/internal/platform/mail/internal/reason"

const (
	ErrRenderFailed      = reason.ErrRenderFailed
	ErrRecipientMissing  = reason.ErrRecipientMissing
	ErrSourceUnavailable = reason.ErrSourceUnavailable
)
