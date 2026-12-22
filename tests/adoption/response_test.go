//go:build integration

package adoption_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"example.com/backend/tests/fixtures/probe"
)

func TestResponseGuard(t *testing.T) {
	t.Parallel()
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
			_, _ = w.Write([]byte(strings.Repeat("x", 8193)))
		case "/limit":
			_, _ = w.Write([]byte(strings.Repeat("x", 8192)))
		case "/partial":
			w.Header().Set("Content-Length", "6")
			_, _ = w.Write([]byte("short"))
		case "/trailer":
			w.Header().Set("Trailer", "X-Unsafe")
			w.WriteHeader(http.StatusOK)
			w.Header().Set("X-Unsafe", probe.Marker)
		case "/redirect":
			http.Redirect(w, r, "/ok", http.StatusFound)
		case "/ok":
			t.Error("probe followed a redirect")
		}
	}))
	defer server.Close()
	for path, status := range map[string]int{"/body": 500, "/oversize": 200, "/trailer": 200, "/partial": 200} {
		r := probe.Get(t.Context(), server.URL+path, 8192)
		if r.Status != status || r.Err == nil || len(r.Body) != 0 || len(r.Header) != 0 {
			t.Fatalf("marker or length check lost the response boundary for %s", path)
		}
	}
	if r := probe.Get(t.Context(), server.URL+"/limit", 8192); r.Err != nil || r.Status != 200 || len(r.Body) != 8192 {
		t.Fatal("probe rejected a response at the limit")
	}
	if r := probe.Get(t.Context(), server.URL+"/redirect", 8192); r.Err != nil || r.Status != 302 || r.Header.Get("Location") != "/ok" {
		t.Fatal("probe lost the redirect response")
	}
	r := probe.WaitReady(t.Context(), server.URL, 200, 8192)
	if r.Status != 503 || r.Err == nil || len(r.Header) != 0 || count.Load() != 1 {
		t.Fatal("retried through a marked 503")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if ready := probe.WaitReady(ctx, server.URL, 200, 8192); ready.Err != nil || ready.Status != 200 {
		t.Fatalf("API readiness failed, HTTP %d (%T)", ready.Status, ready.Err)
	}
}
