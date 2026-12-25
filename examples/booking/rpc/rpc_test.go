package bookingrpc_test

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	bookingrpc "example.com/backend/examples/booking/rpc"
	"example.com/backend/examples/booking/rpc/gen/bookingv1"
	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/runtime"
)

func TestBookingRPCValidation(t *testing.T) {
	if _, err := bookingrpc.NewHandler(nil, nil); err == nil {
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
		if _, err := bookingrpc.NewHandler(pool, delivery); err == nil {
			t.Fatal("accepted incomplete delivery in NewHandler")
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

	t.Run("new_server_validates_server_config_before_db", func(t *testing.T) {
		var connects atomic.Int32
		cfg, err := pgxpool.ParseConfig("postgres://127.0.0.1:1/test?sslmode=disable")
		if err != nil {
			t.Fatal(err)
		}
		cfg.BeforeConnect = func(context.Context, *pgx.ConnConfig) error {
			connects.Add(1)
			return errors.New("unexpected connect")
		}
		noTouchPool, err := pgxpool.NewWithConfig(t.Context(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer noTouchPool.Close()

		trust := bearertest.NewTrustServer(t, http.NotFound)
		_, err = bookingrpc.NewServer(t.Context(), bookingrpc.ServerConfig{
			Server: local.Server{
				ListenOn:           "127.0.0.1:8444",
				TimeoutMillis:      2000,
				MaxBytes:           4096,
				MaxConcurrent:      4,
				ShutdownWaitMillis: 3000,
			},
			Audience: "booking-rpc",
			Peers: map[string]delegation.PeerPolicy{
				"portal.test": {
					ClientID: "booking-portal",
					Methods: map[string]delegation.Grant{
						bookingv1.BookingService_GetReservation_FullMethodName: delegation.RequiresUser,
					},
				},
			},
		}, trust, noTouchPool)
		if err == nil {
			t.Fatal("accepted invalid Server config")
		}
		if connects.Load() != 0 {
			t.Fatalf("NewServer touched database %d times before validating Server config", connects.Load())
		}
	})
}
