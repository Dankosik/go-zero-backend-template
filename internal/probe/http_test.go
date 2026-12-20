//go:build smoke

package probe

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestLocalReplayPeerStartup(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/readyz", "/livez":
			w.WriteHeader(http.StatusOK)
		case "/v1/double":
			if calls.Add(1) != 2 {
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
	positive := Post{Body: `{"value":5}`, Status: http.StatusOK, Want: `{"result":10}`, WaitForPeer: true}
	HTTPWithLocalReplay(t, "/v1/double", []Post{positive}, nil, nil)
	if got := calls.Load(); got != 2 {
		t.Fatalf("got %d requests, want one unavailable and one successful calculation", got)
	}
	t.Setenv("SMOKE_MODE", "outage")
	outage := Post{Body: positive.Body, Status: http.StatusServiceUnavailable, Want: "unavailable"}
	HTTPWithLocalReplay(t, "/v1/double", []Post{positive}, []Post{outage}, nil)
	if got := calls.Load(); got != 3 {
		t.Fatalf("got %d total requests, want a single outage check", got)
	}
}
