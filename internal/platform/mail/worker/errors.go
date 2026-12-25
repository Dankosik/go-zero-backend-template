package mailworker

import "time"

type reasonError string

func (e reasonError) Error() string     { return string(e) }
func (e reasonError) JobReason() string { return string(e) }

// Low-cardinality failure reasons safe for River telemetry, logs, and database error codes.
const (
	ErrRetryable         reasonError = "mail_retryable"
	ErrPermanent         reasonError = "mail_permanent"
	ErrRateLimited       reasonError = "mail_rate_limited"
	ErrRenderFailed      reasonError = "mail_render_failed"
	ErrRecipientMissing  reasonError = "mail_recipient_missing"
	ErrSourceUnavailable reasonError = "mail_source_unavailable"
)

// RateLimitError signals provider throttling with an optional Retry-After delay.
type RateLimitError struct {
	RetryAfter time.Duration
}

// Error implements error using a low-cardinality token.
func (*RateLimitError) Error() string { return string(ErrRateLimited) }

// JobReason implements jobs.ReasonError.
func (*RateLimitError) JobReason() string { return string(ErrRateLimited) }

// Is matches ErrRateLimited.
func (*RateLimitError) Is(target error) bool {
	return target == ErrRateLimited
}
