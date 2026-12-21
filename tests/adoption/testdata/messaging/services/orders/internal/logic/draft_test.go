package logic

import (
	"context"
	"errors"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"example.com/backend/internal/platform/local"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/tests/adoption/testdata/messaging/internal/gen/catalogv1"
	"example.com/backend/tests/adoption/testdata/messaging/services/orders/internal/repository"

	"google.golang.org/grpc"
)

type catalog struct {
	catalogv1.UnimplementedCatalogServiceServer
	budgets chan time.Duration
}

func (c catalog) GetOffer(ctx context.Context, req *catalogv1.GetOfferRequest) (*catalogv1.GetOfferResponse, error) {
	end, _ := ctx.Deadline()
	c.budgets <- time.Until(end)
	return &catalogv1.GetOfferResponse{
		ProductId: req.ProductId, AmountMinor: new(int64(100)), Currency: "USD", OfferRevision: new(int64(7)),
	}, nil
}

func TestCatalogBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		listener, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		budgets := make(chan time.Duration, 2)
		server := grpc.NewServer()
		catalogv1.RegisterCatalogServiceServer(server, catalog{budgets: budgets})
		go func() {
			if err := server.Serve(listener); err != nil {
				t.Error(err)
			}
		}()
		defer server.Stop()
		cfg := local.Config{Profile: "local", ListenOn: "127.0.0.1:8080", MaxBytes: 4096, MaxConcurrent: 32, TimeoutMillis: 1800}
		conn, err := peer.Connect(cfg, local.Peer{Target: listener.Addr().String(), TimeoutMillis: 400})
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		d := Drafts{Catalog: catalogv1.NewCatalogServiceClient(conn)}
		intent := repository.Intent{ProductID: "product", AmountMinor: 100, Currency: "USD", OfferRevision: 7}
		for _, tc := range []struct {
			remaining, want time.Duration
			canceled        bool
			wantErr         error
		}{
			{1800 * time.Millisecond, 400 * time.Millisecond, false, nil},
			{1200 * time.Millisecond, 300 * time.Millisecond, false, nil},
			{950 * time.Millisecond, 50 * time.Millisecond, false, nil},
			{900 * time.Millisecond, 0, false, context.DeadlineExceeded},
			{899 * time.Millisecond, 0, false, context.DeadlineExceeded},
			{900 * time.Millisecond, 0, true, context.Canceled},
			{901 * time.Millisecond, 0, true, context.Canceled},
		} {
			ctx, cancel := context.WithTimeout(t.Context(), tc.remaining)
			if tc.canceled {
				cancel()
			}
			err := d.offer(ctx, intent)
			cancel()
			if !errors.Is(err, tc.wantErr) {
				t.Errorf("remaining %v, canceled %v: got %v, want %v", tc.remaining, tc.canceled, err, tc.wantErr)
			}
			if tc.want == 0 {
				if len(budgets) != 0 {
					t.Fatalf("remaining %v, canceled %v: unexpected Catalog call", tc.remaining, tc.canceled)
				}
				continue
			}
			if len(budgets) != 1 {
				t.Fatalf("remaining %v: got %d calls, want one", tc.remaining, len(budgets))
			}
			if got := <-budgets; got != tc.want {
				t.Errorf("remaining %v: got budget %v, want %v", tc.remaining, got, tc.want)
			}
		}
	})
}
