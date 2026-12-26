// Package reason defines the closed set of mail failure codes safe for persistence and telemetry.
package reason

// Error is a mail failure code.
type Error uint8

const (
	ErrRetryable Error = iota + 1
	ErrPermanent
	ErrRateLimited
	ErrRenderFailed
	ErrRecipientMissing
	ErrSourceUnavailable
)

func (e Error) Error() string {
	switch e {
	case ErrRetryable:
		return "mail_retryable"
	case ErrPermanent:
		return "mail_permanent"
	case ErrRateLimited:
		return "mail_rate_limited"
	case ErrRenderFailed:
		return "mail_render_failed"
	case ErrRecipientMissing:
		return "mail_recipient_missing"
	case ErrSourceUnavailable:
		return "mail_source_unavailable"
	default:
		return ""
	}
}

// JobReason returns the low-cardinality code used by the job runner.
func (e Error) JobReason() string { return e.Error() }
