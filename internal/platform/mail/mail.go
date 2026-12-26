package mail

import (
	"time"

	"example.com/backend/internal/platform/mail/internal/reason"
	"example.com/backend/internal/platform/runtime/strict"
)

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

type Receipt struct {
	Provider  string
	MessageID string
}

func (r Receipt) Valid() bool {
	return strict.CleanBounded(r.Provider, 64) && strict.CleanBounded(r.MessageID, 256)
}

const (
	DefaultSendTimeout = 5 * time.Second
	MinSendTimeout     = 100 * time.Millisecond
	MaxSendTimeout     = 7 * time.Second
)

func ResolveSendTimeoutMillis(ms int64) (time.Duration, bool) {
	if ms == 0 {
		return DefaultSendTimeout, true
	}
	if ms < MinSendTimeout.Milliseconds() || ms > MaxSendTimeout.Milliseconds() {
		return 0, false
	}
	return time.Duration(ms) * time.Millisecond, true
}

const (
	ErrRetryable   = reason.ErrRetryable
	ErrPermanent   = reason.ErrPermanent
	ErrRateLimited = reason.ErrRateLimited
)

type RateLimitError struct {
	RetryAfter time.Duration
}

func (*RateLimitError) Error() string { return ErrRateLimited.Error() }

func (*RateLimitError) JobReason() string { return ErrRateLimited.JobReason() }

func (*RateLimitError) Is(target error) bool {
	return target == ErrRateLimited
}
