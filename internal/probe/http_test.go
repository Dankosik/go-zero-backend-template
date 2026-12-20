//go:build smoke

package probe

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestLocalOperationDuringPeerOutage(t *testing.T) {
	positive := Post{Body: `{"value":5}`, Status: http.StatusOK, Want: `{"result":10}`}
	outage := Post{Body: `{"value":6}`, Status: http.StatusServiceUnavailable, Want: "unavailable"}
	var calls, checks atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/readyz":
			if checks.Add(1) == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
		case "/livez":
			w.WriteHeader(http.StatusOK)
		case "/v1/double":
			calls.Add(1)
			if checks.Load() < 2 {
				t.Error("operation attempted before readiness")
			}
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Error(err)
			}
			if string(body) == outage.Body {
				w.Header().Set("Content-Type", "application/problem+json")
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = fmt.Fprint(w, `{"code":"unavailable","status":503,"title":"Service Unavailable"}`)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprint(w, `{"result":10}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	t.Setenv("SMOKE_ADDR", strings.TrimPrefix(server.URL, "http://"))
	t.Setenv("SMOKE_MODE", "healthy")
	HTTPWithLocalOperation(t, "/v1/double", []Post{positive}, nil, nil)
	if got := calls.Load(); got != 1 {
		t.Fatalf("got %d requests, want one operation after readiness", got)
	}
	t.Setenv("SMOKE_MODE", "outage")
	HTTPWithLocalOperation(t, "/v1/double", []Post{positive}, []Post{positive, outage}, nil)
	if got := calls.Load(); got != 3 {
		t.Fatalf("got %d total requests, want one replay and one new operation during outage", got)
	}
}
