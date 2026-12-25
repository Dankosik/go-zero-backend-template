package web

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"example.com/backend/internal/platform/runtime"
)

func TestCanceledBoundListener(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	done := make(chan error, 1)
	go func() { done <- serveBound(ctx, &http.Server{}, listener, time.Second) }()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("startup cancellation: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("canceled startup waited for a future shutdown signal")
	}
	replacement, err := net.Listen("tcp4", listener.Addr().String())
	if err != nil {
		t.Fatal("canceled startup retained the listener")
	}
	replacement.Close()
}

func TestShutdownBudget(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  local.Server
		want time.Duration
	}{
		{"min_https", local.Server{TimeoutMillis: 1000, ShutdownWaitMillis: 4550}, 2550 * time.Millisecond},
		{"shipped_https", local.Server{TimeoutMillis: 2000, ShutdownWaitMillis: 5000}, 3000 * time.Millisecond},
		{"long_timeout_https", local.Server{TimeoutMillis: 5000, ShutdownWaitMillis: 7050}, 5050 * time.Millisecond},
		{"local_1s", local.Server{TimeoutMillis: 1000, ShutdownWaitMillis: 4000}, 2000 * time.Millisecond},
		{"local_2s", local.Server{TimeoutMillis: 2000, ShutdownWaitMillis: 4000}, 2000 * time.Millisecond},
		{"bounded_large_wait", local.Server{TimeoutMillis: 1000, ShutdownWaitMillis: 60000}, 2550 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := shutdownBudget(tc.cfg); got != tc.want {
				t.Fatalf("shutdownBudget(%+v) = %v, want %v", tc.cfg, got, tc.want)
			}
		})
	}
}

func TestShutdownServerBoundsStuckHandler(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		close(entered)
		<-release
	}))
	defer srv.Close()
	defer close(release)

	reqDone := make(chan struct{})
	go func() {
		defer close(reqDone)
		resp, err := srv.Client().Get(srv.URL)
		if err == nil {
			_ = resp.Body.Close()
		}
	}()
	<-entered

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	start := time.Now()
	err := shutdownServer(canceled, srv.Config, 50*time.Millisecond)
	elapsed := time.Since(start)
	if !errors.Is(err, ErrServe) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdownServer got %v, want ErrServe + context.DeadlineExceeded", err)
	}
	if elapsed > time.Second {
		t.Fatalf("shutdownServer took %v, expected bounded exit", elapsed)
	}
	<-reqDone
}
