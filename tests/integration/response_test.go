//go:build data

package integration_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"example.com/backend/internal/probe"
)

func TestResponseGuard(t *testing.T) {
	var count atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/readyz":
			if count.Add(1) == 1 {
				w.Header().Set("X-Unsafe", probe.Marker)
				w.WriteHeader(http.StatusServiceUnavailable)
			}
		case "/body":
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(probe.Marker))
		case "/oversize":
			_, _ = w.Write([]byte(strings.Repeat("x", 8192) + probe.Marker))
		case "/trailer":
			w.Header().Set("Trailer", "X-Unsafe")
			w.WriteHeader(http.StatusOK)
			w.Header().Set("X-Unsafe", probe.Marker)
		case "/redirect":
			http.Redirect(w, r, "/ok", http.StatusFound)
		}
	}))
	defer server.Close()
	for path, status := range map[string]int{"/body": 500, "/oversize": 200, "/trailer": 200} {
		r := probe.Send(t.Context(), server.URL+path, "", "application/json", 8192)
		if r.Status != status || r.Err == nil || len(r.Body) != 0 {
			t.Fatalf("marker or length check lost the response boundary for %s", path)
		}
	}
	if r := probe.Send(t.Context(), server.URL+"/redirect", "", "application/json", 8192); r.Status != 302 {
		t.Fatal("probe followed a redirect")
	}
	r := probe.WaitReady(t.Context(), server.URL, 200, 8192)
	if r.Status != 503 || r.Err == nil || count.Load() != 1 {
		t.Fatal("retried through a marked 503")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if ready := probe.WaitReady(ctx, server.URL, 200, 8192); ready.Err != nil || ready.Status != 200 {
		t.Fatalf("API readiness failed, HTTP %d (%T)", ready.Status, ready.Err)
	}
}
