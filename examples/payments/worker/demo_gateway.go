package payworker

import (
	"context"
	"strings"
)

// DemoGateway simulates charges deterministically without storing charge history.
// Real products replace this with their payment SDK adapter implementing Gateway.
type DemoGateway struct{}

// Charge approves tokens unless prefixed with "tok_decline_" and derives the provider charge ID from PaymentID.
func (DemoGateway) Charge(_ context.Context, req ChargeRequest) (ChargeResult, error) {
	if strings.HasPrefix(req.PaymentToken, "tok_decline_") {
		return ChargeResult{
			Status:           StatusDeclined,
			ProviderName:     "demo",
			ProviderChargeID: "chg_" + req.PaymentID,
			DeclineCode:      "card_declined",
		}, nil
	}
	return ChargeResult{
		Status:           StatusSucceeded,
		ProviderName:     "demo",
		ProviderChargeID: "chg_" + req.PaymentID,
	}, nil
}

// Status always simulates a confirmed absence, even after a call to Charge.
func (DemoGateway) Status(_ context.Context, _ string) (ChargeResult, bool, error) {
	return ChargeResult{}, false, nil
}
