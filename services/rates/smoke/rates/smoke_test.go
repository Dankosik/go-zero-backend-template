//go:build smoke

package smoke_test

import (
	"context"
	"testing"

	"example.com/backend/internal/gen/ratesv1"
	"example.com/backend/internal/probe"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestSmoke(t *testing.T) {
	probe.RPC(t, func(ctx context.Context, conn grpc.ClientConnInterface) {
		client := ratesv1.NewRatesServiceClient(conn)
		reply, err := client.GetRate(ctx, &ratesv1.GetRateRequest{Tier: new("priority")})
		if err != nil || reply == nil || reply.Tier == nil || reply.GetTier() != "priority" || reply.RateBps == nil || reply.GetRateBps() != 250 {
			t.Fatalf("unexpected priority rate (%v)", err)
		}
		_, err = client.GetRate(ctx, &ratesv1.GetRateRequest{Tier: new(probe.Marker)})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatal("expected InvalidArgument for unknown tier")
		}
	})
}
