//go:build smoke

package smoke_test

import (
	"context"
	"testing"

	"example.com/backend/internal/probe"
	"example.com/backend/tests/adoption/testdata/messaging/internal/gen/catalogv1"
	"google.golang.org/grpc"
)

func TestSmoke(t *testing.T) {
	probe.RPC(t, func(ctx context.Context, conn grpc.ClientConnInterface) {
		req := &catalogv1.GetOfferRequest{ProductId: "00000000-0000-4000-8000-000000000001"}
		out, err := catalogv1.NewCatalogServiceClient(conn).GetOffer(ctx, req)
		if err != nil || out.GetProductId() != req.ProductId || out.GetAmountMinor() != 100 || out.GetCurrency() != "USD" || out.GetOfferRevision() != 7 {
			t.Fatalf("unexpected offer (%v)", err)
		}
	})
}
