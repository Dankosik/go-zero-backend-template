package bookingrpc_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	bookingrpc "example.com/backend/examples/booking/rpc"
	"example.com/backend/examples/booking/rpc/gen/bookingv1"
)

func TestBookingRPCValidation(t *testing.T) {
	if _, err := bookingrpc.NewHandler(nil); err == nil {
		t.Fatal("accepted nil database pool")
	}
	pool, err := pgxpool.New(t.Context(), "postgres://127.0.0.1:1/test?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	for _, delivery := range []*bookingrpc.Delivery{
		{AccessSQL: "SELECT true"},
		{Enqueue: func(context.Context, pgx.Tx, string) error { return nil }},
	} {
		if _, err := bookingrpc.NewHandlerWithDelivery(pool, delivery); err == nil {
			t.Fatal("accepted incomplete delivery in NewHandlerWithDelivery")
		}
	}
	var nilHandler *bookingrpc.Handler
	if _, err := nilHandler.CreateReservation(t.Context(), &bookingv1.CreateReservationRequest{}); status.Code(err) != codes.Unavailable {
		t.Fatalf("nil handler create = %v, want Unavailable", err)
	}
	if _, err := nilHandler.GetReservation(t.Context(), &bookingv1.GetReservationRequest{}); status.Code(err) != codes.Unavailable {
		t.Fatalf("nil handler get = %v, want Unavailable", err)
	}
	var zeroHandler bookingrpc.Handler
	if _, err := zeroHandler.CreateReservation(t.Context(), &bookingv1.CreateReservationRequest{}); status.Code(err) != codes.Unavailable {
		t.Fatalf("zero handler create = %v, want Unavailable", err)
	}
	if _, err := zeroHandler.GetReservation(t.Context(), &bookingv1.GetReservationRequest{}); status.Code(err) != codes.Unavailable {
		t.Fatalf("zero handler get = %v, want Unavailable", err)
	}
}
