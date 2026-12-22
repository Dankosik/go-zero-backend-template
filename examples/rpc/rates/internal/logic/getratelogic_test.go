package logic

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/rpc/gen/ratesv1"
)

func TestGetRate(t *testing.T) {
	rates := NewGetRateLogic(t.Context(), nil)
	for tier, rate := range map[string]int64{"standard": 100, "priority": 250} {
		reply, err := rates.GetRate(&ratesv1.GetRateRequest{Tier: &tier})
		if err != nil || reply.GetTier() != tier || reply.GetRateBps() != rate {
			t.Errorf("rate for %q = %v, %v", tier, reply, err)
		}
	}
	for _, req := range []*ratesv1.GetRateRequest{
		nil, {}, {Tier: new("")}, {Tier: new("free")}, {Tier: new("Priority")},
	} {
		reply, err := rates.GetRate(req)
		if reply != nil || status.Code(err) != codes.InvalidArgument {
			t.Errorf("rate for %v = %v, %v", req, reply, err)
		}
	}
}

func TestGetRateCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	reply, err := NewGetRateLogic(ctx, nil).GetRate(&ratesv1.GetRateRequest{Tier: new("standard")})
	if reply != nil || status.Code(err) != codes.Canceled {
		t.Fatalf("canceled lookup returned %v, %v", reply, err)
	}
}
