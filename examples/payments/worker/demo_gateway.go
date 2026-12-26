package payworker

import (
	"context"
	"strings"
)

type DemoGateway struct{}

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

func (DemoGateway) Status(_ context.Context, _ string) (ChargeResult, bool, error) {
	return ChargeResult{}, false, nil
}
