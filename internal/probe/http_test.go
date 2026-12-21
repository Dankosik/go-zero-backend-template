//go:build smoke

package probe

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"example.com/backend/internal/platform/local"
	"example.com/backend/internal/platform/web"
	"github.com/zeromicro/go-zero/rest"
)

func TestSendRequest(t *testing.T) {
	server, err := web.New("probe", local.Config{
		Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct{ method, path, media, body string }{
		{http.MethodGet, "/items/42", "", ""},
		{http.MethodPost, "/items", "", ""},
		{http.MethodPatch, "/items/17", "application/merge-patch+json", `{"size":3}`},
		{http.MethodDelete, "/items/8", "", ""},
	}
	const query = "?tag=a%2Bb&tag=a+b"
	for _, tc := range cases {
		route := "/items/:id"
		if tc.method == http.MethodPost {
			route = "/items"
		}
		server.Routes.AddRoute(rest.Route{Method: tc.method, Path: route, Handler: func(w http.ResponseWriter, r *http.Request) {
			body, err := io.ReadAll(r.Body)
			if err != nil || r.Method != tc.method || r.RequestURI != tc.path+query || string(body) != tc.body ||
				!slices.Equal(r.URL.Query()["tag"], []string{"a+b", "a b"}) ||
				!slices.Equal(r.Header.Values("X-Region"), []string{"west", "east"}) ||
				r.Header.Get("Authorization") != "Bearer fixture" || r.Header.Get("Cookie") != "choice=small" ||
				r.Header.Get("Content-Type") != tc.media {
				t.Errorf("unexpected request for %s %s", tc.method, tc.path)
			}
			w.WriteHeader(http.StatusNoContent)
		}})
	}
	router, err := rest.NewServerless(server.Routes)
	if err != nil {
		t.Fatal(err)
	}
	target := httptest.NewServer(http.HandlerFunc(router.Serve))
	defer target.Close()
	for _, tc := range cases {
		t.Run(tc.method, func(t *testing.T) {
			req, err := http.NewRequestWithContext(t.Context(), tc.method, target.URL+tc.path+query, strings.NewReader(tc.body))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Add("X-Region", "west")
			req.Header.Add("X-Region", "east")
			req.Header.Set("Authorization", "Bearer fixture")
			req.Header.Set("Cookie", "choice=small")
			if tc.media != "" {
				req.Header.Set("Content-Type", tc.media)
			}
			if r := Send(req, 4096); r.Err != nil || r.Status != http.StatusNoContent {
				t.Fatalf("want HTTP 204, got %d (%v)", r.Status, r.Err)
			}
		})
	}
}

func TestSendThroughRecovery(t *testing.T) {
	const failures = 50
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) <= failures {
			w.Header().Set("Content-Type", "application/problem+json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = fmt.Fprint(w, `{"code":"unavailable","status":503,"title":"Service Unavailable"}`)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"result":10}`)
	}))
	defer server.Close()
	for i := 1; i <= failures+1; i++ {
		r := Get(t.Context(), server.URL, 4096)
		if n := calls.Load(); n != int32(i) {
			t.Fatalf("sent %d requests, server received %d", i, n)
		}
		if i <= failures {
			r.check(t, http.StatusServiceUnavailable, "unavailable")
		} else {
			r.check(t, http.StatusOK, `{"result":10}`)
		}
	}
}

func TestSendCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cancel()
		<-r.Context().Done()
	}))
	defer server.Close()
	if r := Get(ctx, server.URL, 4096); !errors.Is(r.Err, context.Canceled) {
		t.Fatalf("expected cancellation, got HTTP %d (%v)", r.Status, r.Err)
	}
}

func TestLocalOperationDuringPeerOutage(t *testing.T) {
	positive := Post{Body: `{"source":"local"}`, Status: http.StatusOK, Want: `{"result":10}`}
	outage := Post{Body: `{"source":"remote"}`, Status: http.StatusServiceUnavailable, Want: "unavailable"}
	unavailable := func(w http.ResponseWriter) {
		w.Header().Set("Content-Type", "application/problem+json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = fmt.Fprint(w, `{"code":"unavailable","status":503,"title":"Service Unavailable"}`)
	}
	var offline atomic.Bool
	var local, remote, checks atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
	defer server.Close()
	t.Setenv("SMOKE_ADDR", strings.TrimPrefix(server.URL, "http://"))
	t.Setenv("SMOKE_MODE", "healthy")
	HTTP(t, "/operation", []Post{positive}, nil, nil)
	if got := local.Load(); got != 1 {
		t.Fatalf("got %d requests, want one operation after readiness", got)
	}
	t.Setenv("SMOKE_MODE", "outage")
	offline.Store(true)
	HTTP(t, "/operation", []Post{positive}, []Post{positive, outage}, nil)
	if l, r := local.Load(), remote.Load(); l != 2 || r != 1 {
		t.Fatalf("got %d local and %d remote requests, want one healthy call and both operations during outage", l, r)
	}
}
