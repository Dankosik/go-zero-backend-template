package rates_test

import (
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/rpc/gen/ratesv1"
	"example.com/backend/examples/rpc/rates"
)

func TestGetRate(t *testing.T) {
	service := rates.Service{}
	for tier, rate := range map[string]int64{"standard": 100, "priority": 250} {
		reply, err := service.GetRate(t.Context(), &ratesv1.GetRateRequest{Tier: &tier})
		if err != nil || reply.GetTier() != tier || reply.GetRateBps() != rate {
			t.Errorf("rate for %q = %v, %v", tier, reply, err)
		}
	}
	for _, req := range []*ratesv1.GetRateRequest{
		nil, {}, {Tier: new("")}, {Tier: new("free")}, {Tier: new("Priority")},
	} {
		reply, err := service.GetRate(t.Context(), req)
		if reply != nil || status.Code(err) != codes.InvalidArgument {
			t.Errorf("rate for %v = %v, %v", req, reply, err)
		}
	}
}
