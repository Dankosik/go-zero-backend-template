package logic

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/messaging/orders/internal/repository"
	"example.com/backend/examples/rpc/gen/catalogv1"
	"example.com/backend/internal/platform/peer/rpcclient"
)

type catalog struct {
	catalogv1.UnimplementedCatalogServiceServer
	budgets chan time.Duration
	reply   atomic.Pointer[catalogv1.GetOfferResponse]
	err     atomic.Pointer[error]
}

func (c *catalog) GetOffer(ctx context.Context, req *catalogv1.GetOfferRequest) (*catalogv1.GetOfferResponse, error) {
	if c.budgets != nil {
		end, _ := ctx.Deadline()
		c.budgets <- time.Until(end)
	}
	if ep := c.err.Load(); ep != nil && *ep != nil {
		return nil, *ep
	}
	if r := c.reply.Load(); r != nil {
		return r, nil
	}
	return &catalogv1.GetOfferResponse{
		ProductId: req.GetProductId(), AmountMinor: new(int64(100)), Currency: "USD", OfferRevision: new(int64(7)),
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
		catalogv1.RegisterCatalogServiceServer(server, &catalog{budgets: budgets})
		go func() {
			if err := server.Serve(listener); err != nil {
				t.Error(err)
			}
		}()
		defer server.Stop()
		caller := rpcclient.Caller{ListenOn: "127.0.0.1:8080", MaxBytes: 4096, TimeoutMillis: 1800}
		conn, err := rpcclient.ConnectLocal("catalog", caller, rpcclient.Target{Target: listener.Addr().String(), TimeoutMillis: 400})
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

func TestCatalogOfferClassification(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	stub := &catalog{}
	server := grpc.NewServer()
	catalogv1.RegisterCatalogServiceServer(server, stub)
	go func() {
		if err := server.Serve(listener); err != nil {
			t.Error(err)
		}
	}()
	defer server.Stop()

	caller := rpcclient.Caller{ListenOn: "127.0.0.1:8080", MaxBytes: 4096, TimeoutMillis: 1800}
	conn, err := rpcclient.ConnectLocal("catalog", caller, rpcclient.Target{Target: listener.Addr().String(), TimeoutMillis: 400})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	d := Drafts{Catalog: catalogv1.NewCatalogServiceClient(conn)}
	intent := repository.Intent{ProductID: "product", AmountMinor: 100, Currency: "USD", OfferRevision: 7}

	for _, tc := range []struct {
		name    string
		reply   *catalogv1.GetOfferResponse
		rpcErr  error
		wantErr error
	}{
		{
			name:    "wrong_product_id",
			reply:   &catalogv1.GetOfferResponse{ProductId: "other", AmountMinor: new(int64(100)), Currency: "USD", OfferRevision: new(int64(7))},
			wantErr: ErrInvalidReply,
		},
		{
			name:    "nil_amount",
			reply:   &catalogv1.GetOfferResponse{ProductId: "product", Currency: "USD", OfferRevision: new(int64(7))},
			wantErr: ErrInvalidReply,
		},
		{
			name:    "negative_amount",
			reply:   &catalogv1.GetOfferResponse{ProductId: "product", AmountMinor: new(int64(-1)), Currency: "USD", OfferRevision: new(int64(7))},
			wantErr: ErrInvalidReply,
		},
		{
			name:    "non_usd_currency",
			reply:   &catalogv1.GetOfferResponse{ProductId: "product", AmountMinor: new(int64(100)), Currency: "EUR", OfferRevision: new(int64(7))},
			wantErr: ErrInvalidReply,
		},
		{
			name:    "zero_offer_revision",
			reply:   &catalogv1.GetOfferResponse{ProductId: "product", AmountMinor: new(int64(100)), Currency: "USD", OfferRevision: new(int64(0))},
			wantErr: ErrInvalidReply,
		},
		{
			name:    "amount_drift",
			reply:   &catalogv1.GetOfferResponse{ProductId: "product", AmountMinor: new(int64(101)), Currency: "USD", OfferRevision: new(int64(7))},
			wantErr: ErrConflict,
		},
		{
			name:    "revision_drift",
			reply:   &catalogv1.GetOfferResponse{ProductId: "product", AmountMinor: new(int64(100)), Currency: "USD", OfferRevision: new(int64(8))},
			wantErr: ErrConflict,
		},
		{
			name:    "rpc_internal",
			rpcErr:  status.Error(codes.Internal, "boom"),
			wantErr: repository.ErrUnavailable,
		},
		{
			name:    "rpc_deadline",
			rpcErr:  status.Error(codes.DeadlineExceeded, "slow"),
			wantErr: context.DeadlineExceeded,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub.reply.Store(tc.reply)
			if tc.rpcErr != nil {
				errVal := tc.rpcErr
				stub.err.Store(&errVal)
			} else {
				stub.err.Store(nil)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 1500*time.Millisecond)
			defer cancel()
			if err := d.offer(ctx, intent); !errors.Is(err, tc.wantErr) {
				t.Fatalf("got %v, want %v", err, tc.wantErr)
			}
		})
	}
}
