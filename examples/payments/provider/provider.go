package provider

import (
	"context"
	"crypto/sha256"
	"time"

	"example.com/backend/internal/platform/runtime/strict"
)

const (
	MaxProviderNameOutcomeBytes = 64
	MaxDeclineCodeBytes         = 128
	MaxProviderChargeIDBytes    = 256
	MaxDedupeScopeBytes         = 512
)

type ChargeStatus string

const (
	StatusProcessing ChargeStatus = "processing"
	StatusSucceeded  ChargeStatus = "succeeded"
	StatusDeclined   ChargeStatus = "declined"
)

type OutcomeKind int

const (
	OutcomeRejectedPermanent OutcomeKind = iota + 1
	OutcomeRetryableConfig
	OutcomeRateLimited
	OutcomeUnavailablePreSend
	OutcomeConcurrent
	OutcomeConflict
	OutcomeUnconfirmed
	OutcomeInvalidReply
	OutcomeInquiryUnavailable
)

type Error struct {
	Kind OutcomeKind
	Code error
}

func (e *Error) Error() string {
	if e == nil || e.Code == nil {
		return "payment_unconfirmed"
	}
	return e.Code.Error()
}

func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Code
}

type Capabilities struct {
	ProviderName      string
	DedupeScope       string
	IdempotencyWindow time.Duration
	LookupByReference bool
	LookupLagGrace    time.Duration
}

func ValidNameForOutcome(name string) bool {
	return strict.CleanBounded(name, MaxProviderNameOutcomeBytes)
}

type ChargeRequest struct {
	PaymentID     string
	ReservationID string
	AmountMinor   int64
	Currency      string
	PaymentToken  string
	AttemptID     string
}

type OutboundCharge struct {
	RequestSHA256 [sha256.Size]byte
	Send          func(ctx context.Context) (ChargeResult, error)
}

type ChargeResult struct {
	ProviderName     string
	ProviderChargeID string
	MerchantRef      string
	AmountMinor      int64
	Currency         string
	Status           ChargeStatus
	DeclineCode      string
	Replayed         bool
	SettledAt        time.Time
}

type InquiryResult struct {
	Found  bool
	Charge ChargeResult
}

type Provider interface {
	Capabilities() Capabilities
	PrepareCharge(req ChargeRequest) (OutboundCharge, error)
	Inquire(ctx context.Context, paymentID, providerChargeID string) (InquiryResult, error)
}

type VerifiedCharge struct {
	ByReference      bool
	ProviderName     string
	ProviderChargeID string
	DedupeScope      string
	MerchantRef      string
	AmountMinor      int64
	Currency         string
	Status           ChargeStatus
	DeclineCode      string
	SettledAt        time.Time
}
