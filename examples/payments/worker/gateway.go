package payworker

import (
	"context"
	"strings"

	"example.com/backend/internal/platform/runtime/strict"
)

type ChargeStatus string

const (
	StatusNotAccepted ChargeStatus = "not_accepted"
	StatusProcessing  ChargeStatus = "processing"
	StatusSucceeded   ChargeStatus = "succeeded"
	StatusDeclined    ChargeStatus = "declined"

	MaxProviderNameBytes     = 64
	MaxProviderChargeIDBytes = 256
	MaxDeclineCodeBytes      = 64
)

type ChargeRequest struct {
	PaymentID     string
	ReservationID string
	AmountMinor   int64
	Currency      string
	PaymentToken  string
}

type ChargeResult struct {
	Status           ChargeStatus
	ProviderName     string
	ProviderChargeID string
	DeclineCode      string
}

func confirmsNotAccepted(res ChargeResult) bool {
	return res == (ChargeResult{Status: StatusNotAccepted})
}

func validProcessing(res ChargeResult) bool {
	return res.Status == StatusProcessing && ValidProviderProof(res.ProviderName, res.ProviderChargeID)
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

type Gateway interface {
	Charge(ctx context.Context, req ChargeRequest) (ChargeResult, error)
	Status(ctx context.Context, paymentID string) (res ChargeResult, found bool, err error)
}

func ValidProviderName(name string) bool {
	return strict.CleanBounded(name, MaxProviderNameBytes) && !strings.ContainsAny(name, " |")
}

func ValidProviderProof(name, chargeID string) bool {
	return ValidProviderName(name) && strict.CleanBounded(chargeID, MaxProviderChargeIDBytes)
}
