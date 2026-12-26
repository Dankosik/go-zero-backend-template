// Package mail defines the contract for sending rendered email.
package mail

import (
	"time"

	"example.com/backend/internal/platform/mail/internal/reason"
	"example.com/backend/internal/platform/runtime/strict"
)

// Message is a fully rendered email. Empty From and ReplyTo select the sender
// adapter's configured defaults.
type Message struct {
	DeliveryID      string
	From            string
	ReplyTo         string
	To              string
	Subject         string
	Text            string
	HTML            string
	TemplateName    string
	TemplateVersion int64
}

// Receipt records acceptance for delivery. MessageID is the provider's message ID
// or the locally generated SMTP Message-ID.
type Receipt struct {
	Provider  string
	MessageID string
}

// Valid reports whether the receipt has clean, nonempty provider and message IDs
// of at most 64 and 256 bytes respectively.
func (r Receipt) Valid() bool {
	return strict.CleanBounded(r.Provider, 64) && strict.CleanBounded(r.MessageID, 256)
}

const (
	// DefaultSendTimeout is the default per-send deadline.
	DefaultSendTimeout = 5 * time.Second
	// MinSendTimeout is the minimum configured positive per-send timeout for adapters.
	MinSendTimeout = 100 * time.Millisecond
	// MaxSendTimeout is the maximum per-send timeout.
	MaxSendTimeout = 7 * time.Second
)

// ResolveSendTimeoutMillis converts a configured millisecond timeout into a bounded
// per-send duration. Zero selects DefaultSendTimeout. Values outside
// [MinSendTimeout, MaxSendTimeout] return ok == false.
func ResolveSendTimeoutMillis(ms int64) (time.Duration, bool) {
	if ms == 0 {
		return DefaultSendTimeout, true
	}
	d := time.Duration(ms) * time.Millisecond
	if d < MinSendTimeout || d > MaxSendTimeout {
		return 0, false
	}
	return d, true
}

const (
	// ErrRetryable signals a temporary send failure.
	ErrRetryable = reason.ErrRetryable
	// ErrPermanent signals a permanent refusal.
	ErrPermanent = reason.ErrPermanent
	// ErrRateLimited signals provider throttling.
	ErrRateLimited = reason.ErrRateLimited
)

// RateLimitError signals provider throttling with an optional Retry-After delay.
type RateLimitError struct {
	RetryAfter time.Duration
}

// Error implements error using a low-cardinality token.
func (*RateLimitError) Error() string { return ErrRateLimited.Error() }

// JobReason returns the low-cardinality code used by the job runner.
func (*RateLimitError) JobReason() string { return ErrRateLimited.JobReason() }

// Is matches ErrRateLimited.
func (*RateLimitError) Is(target error) bool {
	return target == ErrRateLimited
}
