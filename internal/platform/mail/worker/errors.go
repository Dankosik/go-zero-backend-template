package mailworker

import "example.com/backend/internal/platform/mail/internal/reason"

const (
	// ErrRenderFailed signals a terminal template or rendered message failure.
	ErrRenderFailed = reason.ErrRenderFailed
	// ErrRecipientMissing signals absent recipient data during preparation.
	ErrRecipientMissing = reason.ErrRecipientMissing
	// ErrSourceUnavailable signals a remote preparation failure.
	ErrSourceUnavailable = reason.ErrSourceUnavailable
)
