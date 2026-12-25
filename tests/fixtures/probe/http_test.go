package probe

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestLocalOperationDuringPeerOutage(t *testing.T) {
	positive := Post{Path: "/operation", Body: `{"source":"local"}`, Status: http.StatusOK, Want: `{"result":10}`}
	outage := Post{Path: "/operation", Body: `{"source":"remote"}`, Status: http.StatusServiceUnavailable, Want: "unavailable"}
	unavailable := func(w http.ResponseWriter) {
		w.Header().Set("Content-Type", "application/problem+json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = fmt.Fprint(w, `{"code":"unavailable","status":503,"title":"Service Unavailable"}`)
	}
	var offline atomic.Bool
	var local, remote, checks atomic.Int32
	server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+Marker || r.Header.Get("Cookie") != "session="+Marker {
			t.Error("missing smoke markers")
		}
		if (r.URL.Path == "/operation" && r.Method != http.MethodPost) || (r.URL.Path != "/operation" && r.Method != http.MethodGet) {
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
		}
		switch r.URL.Path {
		case "/readyz":
			if checks.Add(1) == 1 || offline.Load() {
				unavailable(w)
				return
			}
			w.WriteHeader(http.StatusOK)
		case "/livez":
			w.WriteHeader(http.StatusOK)
		case "/operation":
			if checks.Load() < 2 || offline.Load() && checks.Load() < 3 {
				t.Error("operation attempted before checking readiness")
			}
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Error(err)
			}
			if string(body) == outage.Body && offline.Load() {
				remote.Add(1)
				unavailable(w)
				return
			}
			if string(body) != positive.Body {
				t.Errorf("unexpected operation %s", body)
			}
			local.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprint(w, `{"result":10}`)
		default:
			http.NotFound(w, r)
		}
	}))
	server.Start()
	t.Setenv("SMOKE_ADDR", strings.TrimPrefix(server.URL, "http://"))
	t.Setenv("SMOKE_PEERS", `{"rates/rates":"127.0.0.1:8081"}`)
	deps := map[string]Dependency{"rates/rates": {Ready: 503, Outage: []Post{positive, outage}}}
	t.Setenv("SMOKE_MODE", "healthy")
	HTTP(t, []Post{positive}, deps)
	if got := local.Load(); got != 1 {
		t.Fatalf("got %d requests, want one operation after readiness", got)
	}
	t.Setenv("SMOKE_MODE", "outage")
	t.Setenv("SMOKE_OUTAGE", "rates/rates")
	offline.Store(true)
	HTTP(t, []Post{positive}, deps)
	if l, r := local.Load(), remote.Load(); l != 2 || r != 1 {
		t.Fatalf("got %d local and %d remote requests, want one healthy call and both operations during outage", l, r)
	}
}

func TestOptionalPeerRecovery(t *testing.T) {
	var calls atomic.Int32
	var previews atomic.Int32
	server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/readyz", "/livez":
			w.WriteHeader(http.StatusOK)
		case "/final":
			if calls.Add(1) <= 2 {
				w.Header().Set("Content-Type", "application/problem+json")
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = fmt.Fprint(w, `{"code":"offline","status":503,"title":"Dependency unavailable"}`)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprint(w, `{"complete":true}`)
		case "/preview":
			previews.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"complete":%t}`, calls.Load() > 2)
		default:
			http.NotFound(w, r)
		}
	}))
	server.Start()
	t.Setenv("SMOKE_ADDR", strings.TrimPrefix(server.URL, "http://"))
	t.Setenv("SMOKE_PEERS", `{"rates/rates":"127.0.0.1:8081","catalog/catalog":"127.0.0.1:8082"}`)
	deps := map[string]Dependency{
		"rates/rates": {Ready: 503},
		"catalog/catalog": {Ready: 200, Outage: []Post{
			{Path: "/final", Status: 503, Want: "offline"},
			{Path: "/preview", Status: 200, Want: `{"complete":false}`},
		}},
	}
	healthy := []Post{
		{Path: "/final", Status: 200, Want: `{"complete":true}`, WaitForPeers: "offline"},
		{Path: "/preview", Status: 200, Want: `{"complete":true}`},
	}
	t.Setenv("SMOKE_MODE", "outage")
	t.Setenv("SMOKE_OUTAGE", "catalog/catalog")
	HTTP(t, healthy, deps)
	t.Setenv("SMOKE_MODE", "healthy")
	t.Setenv("SMOKE_OUTAGE", "")
	HTTP(t, healthy, deps)
	if calls.Load() != 4 || previews.Load() != 2 {
		t.Fatalf("want an outage, two recovery observations and fresh checks, got %d final and %d preview calls", calls.Load(), previews.Load())
	}
}

func TestHoldAllowsReentryWithoutDeadlock(t *testing.T) {
	t.Parallel()
	h := &Hold{
		armed:   make(chan struct{}),
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	if err := h.Wait(t.Context()); err != nil {
		t.Fatalf("unarmed Wait returned %v, want nil", err)
	}
	close(h.armed)

	errCh := make(chan error, 2)
	var wg sync.WaitGroup
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	for range 2 {
		wg.Go(func() {
			errCh <- h.Wait(ctx)
		})
	}
	select {
	case <-h.entered:
	case <-ctx.Done():
		t.Fatal("Hold.entered was not signaled")
	}
	close(h.release)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("Wait returned %v, want nil", err)
		}
	}
}
