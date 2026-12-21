//go:build foundation

package main

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"example.com/backend/internal/platform/local"
	"example.com/backend/tests/adoption/testdata/messaging/clients/services/calculations/internal/logic"
	"google.golang.org/grpc/connectivity"
)

func TestCloseRatesOnCatalogFailure(t *testing.T) {
	var c config
	if err := local.Load("../../etc/calculations.yaml", &c); err != nil {
		t.Fatal(err)
	}
	c.Peers.Catalog.TimeoutMillis = 0

	var clients serviceContext
	if err := clients.connect(c); err == nil {
		t.Fatal("connected with invalid Catalog timeout")
	}
	if clients.rates == nil || clients.rates.GetState() != connectivity.Shutdown {
		t.Fatal("Rates connection was not closed on Catalog setup failure")
	}
}

func TestPreviewCompletionReserve(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calc := logic.Calculator{
			Rate: func(context.Context, string) (int64, error) { return 250, nil },
			Amount: func(ctx context.Context, _ string) (int64, error) {
				<-ctx.Done()
				return 0, ctx.Err()
			},
		}
		for _, tc := range []struct{ remaining, want time.Duration }{
			{100 * time.Millisecond, 50 * time.Millisecond},
			{time.Second, 120 * time.Millisecond},
		} {
			ctx, cancel := context.WithTimeout(t.Context(), tc.remaining)
			req := httptest.NewRequestWithContext(ctx, "POST", "/preview", strings.NewReader(`{"tier":"priority","product_id":"book"}`))
			req.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			start := time.Now()
			handler(4096, calc.Preview)(w, req)
			elapsed, err := time.Since(start), ctx.Err()
			cancel()
			if elapsed != tc.want || err != nil || w.Code != 200 || w.Body.String() != `{"rate_bps":250,"missing":"catalog"}` {
				t.Fatalf("preview with %v remaining took %v, want %v: HTTP %d %s, parent %v", tc.remaining, elapsed, tc.want, w.Code, w.Body, err)
			}
		}
	})
}
