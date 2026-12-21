//go:build smoke

package smoke_test

import (
	"context"
	"testing"

	"example.com/backend/internal/probe"
	"example.com/backend/tests/adoption/testdata/messaging/internal/gen/catalogv1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestSmoke(t *testing.T) {
	probe.RPC(t, func(ctx context.Context, conn grpc.ClientConnInterface) {
		client := catalogv1.NewCatalogServiceClient(conn)
		req := &catalogv1.GetOfferRequest{ProductId: "00000000-0000-4000-8000-000000000001"}
		reply, err := client.GetOffer(ctx, req)
		if err != nil {
			t.Fatalf("GetOffer failed with %s", status.Code(err))
		}
		if reply.GetProductId() != req.ProductId || reply.GetAmountMinor() != 12345 || reply.GetCurrency() != "USD" || reply.GetOfferRevision() != 7 {
			t.Fatal("expected 12345 USD minor units at revision 7 for the requested product")
		}
		_, err = client.GetOffer(ctx, &catalogv1.GetOfferRequest{ProductId: probe.Marker})
		if status.Code(err) != codes.NotFound {
			t.Fatal("expected NotFound for unknown product")
		}
	})
}
