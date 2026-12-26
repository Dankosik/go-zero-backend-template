package payworker

import (
	"context"
	"strings"

	"example.com/backend/internal/platform/runtime/strict"
)

// ChargeStatus represents a payment gateway settlement state.
type ChargeStatus string

const (
	StatusProcessing ChargeStatus = "processing"
	StatusSucceeded  ChargeStatus = "succeeded"
	StatusDeclined   ChargeStatus = "declined"

	MaxProviderNameBytes     = 64
	MaxProviderChargeIDBytes = 256
	MaxDeclineCodeBytes      = 64
)

// ChargeRequest describes a single idempotent charge attempt sent to Gateway.
type ChargeRequest struct {
	PaymentID     string
	ReservationID string
	AmountMinor   int64
	Currency      string
	PaymentToken  string
}

// ChargeResult reports a gateway charge or status-inquiry outcome.
// All statuses require ProviderName and ProviderChargeID accepted by [ValidProviderProof].
//
//   - StatusSucceeded requires an empty DeclineCode.
//   - StatusProcessing ignores DeclineCode.
//   - StatusDeclined requires a non-empty DeclineCode of at most MaxDeclineCodeBytes,
//     with valid UTF-8, no control characters, and no leading or trailing whitespace.
type ChargeResult struct {
	Status           ChargeStatus
	ProviderName     string
	ProviderChargeID string
	DeclineCode      string
}

func validTerminal(res ChargeResult) bool {
	if !ValidProviderProof(res.ProviderName, res.ProviderChargeID) {
		return false
	}
	switch res.Status {
	case StatusSucceeded:
		return res.DeclineCode == ""
	case StatusDeclined:
		return strict.CleanBounded(res.DeclineCode, MaxDeclineCodeBytes)
	default:
		return false
	}
}

// Gateway is the payment-provider boundary used by Worker.
// Charge uses PaymentID as its stable idempotency key. Worker queries Status
// with the same PaymentID before retrying an uncertain Charge.
// Return a confirmed decline as a ChargeResult with a nil error.
// A call error means the attempt is unconfirmed regardless of the other return values.
// Status returns found == true for a confirmed result. It must return
// found == false, err == nil only when the gateway confirms no charge exists for
// paymentID (making it safe to issue Charge). An uncertain inquiry requires a non-nil error.
type Gateway interface {
	Charge(ctx context.Context, req ChargeRequest) (ChargeResult, error)
	Status(ctx context.Context, paymentID string) (res ChargeResult, found bool, err error)
}

// ValidProviderName checks for a non-empty UTF-8 name of at most MaxProviderNameBytes.
// It rejects control characters, leading or trailing whitespace, ASCII spaces, and pipes.
func ValidProviderName(name string) bool {
	return strict.CleanBounded(name, MaxProviderNameBytes) && !strings.ContainsAny(name, " |")
}

// ValidProviderProof requires a valid provider name and a non-empty UTF-8 charge ID of at
// most MaxProviderChargeIDBytes, without control characters or leading or trailing whitespace.
func ValidProviderProof(name, chargeID string) bool {
	return ValidProviderName(name) && strict.CleanBounded(chargeID, MaxProviderChargeIDBytes)
}
