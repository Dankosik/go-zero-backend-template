package catalog_test

import (
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/rpc/catalog"
	"example.com/backend/examples/rpc/gen/catalogv1"
)

func TestGetOffer(t *testing.T) {
	const product = "00000000-0000-4000-8000-000000000001"
	for _, amount := range []int64{12345, 100} {
		server := catalog.Service{AmountMinor: amount}
		offer, err := server.GetOffer(t.Context(), &catalogv1.GetOfferRequest{ProductId: product})
		if err != nil || offer.GetProductId() != product || offer.GetAmountMinor() != amount ||
			offer.GetCurrency() != "USD" || offer.GetOfferRevision() != 7 {
			t.Fatalf("want %d USD minor units at revision 7, got %v, %v", amount, offer, err)
		}
		offer, err = server.GetOffer(t.Context(), &catalogv1.GetOfferRequest{ProductId: "unknown"})
		if offer != nil || status.Code(err) != codes.NotFound {
			t.Fatalf("unknown product returned %v, %v", offer, err)
		}
	}
}
