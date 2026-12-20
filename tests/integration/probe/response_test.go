//go:build data

package probe_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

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
		r := request(t.Context(), server.URL, path, "")
		if r.status != status || r.err == nil || r.body != "" {
			t.Fatalf("marker or length check lost the response boundary for %s", path)
		}
	}
	if r := request(t.Context(), server.URL, "/redirect", ""); r.status != 302 {
		t.Fatal("probe followed a redirect")
	}
	r := probe.WaitReady(t.Context(), server.URL, 200, 8192)
	if r.Status != 503 || r.Err == nil || count.Load() != 1 {
		t.Fatal("retried through a marked 503")
	}
	awaitReady(t, server.URL)
}
