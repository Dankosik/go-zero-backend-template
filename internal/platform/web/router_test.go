package web

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/zeromicro/go-zero/rest/router"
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

func TestRouterPreservesFlushForMatchedRoutesAndNotFound(t *testing.T) {
	routes := sanitizedTraceRouter{Router: router.NewRouter(), name: "test"}
	flush := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Error(err)
		}
	})
	if err := routes.Handle("GET", "/items/:id", flush); err != nil {
		t.Fatal(err)
	}
	routes.SetNotFoundHandler(routes.trace("OTHER", "not_found", flush))
	for _, path := range []string{"/items/42", "/missing"} {
		w := httptest.NewRecorder()
		routes.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, http.NoBody))
		if !w.Flushed {
			t.Errorf("%s lost the underlying flusher", path)
		}
	}
}
