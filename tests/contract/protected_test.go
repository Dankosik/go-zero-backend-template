//go:build foundation

package contract_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"

	"example.com/backend/internal/platform/local"
	"example.com/backend/internal/platform/testkit/mtls"
	"example.com/backend/internal/platform/web"

	"github.com/zeromicro/go-zero/core/proc"
	"github.com/zeromicro/go-zero/rest"
)

func protectedSettings(t *testing.T) (local.Server, web.TLS) {
	t.Helper()
	dir := t.TempDir()
	if err := mtls.Write(dir); err != nil {
		t.Fatal(err)
	}
	c := local.Server{ListenOn: address(t), TimeoutMillis: 1000, ShutdownWaitMillis: 4000, MaxConcurrent: 1, MaxBytes: 256}
	return c, web.TLS{CertFile: dir + "/server.pem", KeyFile: dir + "/server.key"}
}

func TestProtectedRoutes(t *testing.T) {
	c, files := protectedSettings(t)
	usable := false
	v := web.Verifier{
		Ready: func(context.Context) bool { return usable },
		Authenticate: func(r *http.Request) *http.Request {
			if r.Header.Get("Authorization") == "Bearer "+marker {
				return r
			}
			return nil
		},
	}
	for _, invalid := range []web.Verifier{{}, {Ready: v.Ready}, {Authenticate: v.Authenticate}, v} {
		if _, err := web.NewProtected(t.Context(), "protected", c, files, invalid, nil); !errors.Is(err, web.ErrTrust) {
			t.Fatal("missing verification did not block startup")
		}
	}
	usable = true
	s, err := web.NewProtected(t.Context(), "protected", c, files, v, nil)
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	handle := func(w http.ResponseWriter, _ *http.Request) { calls++; w.WriteHeader(204) }
	s.Routes.AddRoute(rest.Route{Method: "GET", Path: "/read", Handler: handle})
	s.Routes.AddRoutes([]rest.Route{{Method: "POST", Path: "/new/:id", Handler: handle}, {Method: "POST", Path: "/livez", Handler: handle}})
	routes, err := rest.NewServerless(s.Routes)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ method, path string }{
		{"GET", "/read"}, {"POST", "/new/7"}, {"POST", "/livez"},
	} {
		r := httptest.NewRequestWithContext(t.Context(), tc.method, tc.path, nil)
		w := httptest.NewRecorder()
		routes.Serve(w, r)
		if w.Code != 401 || w.Header().Get("WWW-Authenticate") != "Bearer" || calls != 0 {
			t.Fatal("unprotected route", tc)
		}
	}
	r := httptest.NewRequestWithContext(t.Context(), "POST", "/new/7", nil)
	r.Header.Set("Authorization", "Bearer "+marker)
	w := httptest.NewRecorder()
	routes.Serve(w, r)
	if w.Code != 204 || calls != 1 {
		t.Fatal("approved caller did not reach new route")
	}
	usable = false
	w = httptest.NewRecorder()
	routes.Serve(w, r)
	if w.Code != 503 || calls != 1 {
		t.Fatal("request admitted without usable verification")
	}
}

func TestTermBeforeServing(t *testing.T) {
	if os.Getenv("TEST_TERM_BEFORE_SERVING") == "" {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestTermBeforeServing$")
		cmd.Env = append(os.Environ(), "TEST_TERM_BEFORE_SERVING=1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("startup stuck or failed: %v %s", err, out)
		}
		return
	}
	c, files := protectedSettings(t)
	ctx, cancel := local.Startup(3 * time.Second)
	defer cancel()
	v := web.Verifier{Ready: func(context.Context) bool { return true }, Authenticate: func(r *http.Request) *http.Request { return r }}
	s, err := web.NewProtected(ctx, "stopping", c, files, v, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Routes.Stop()
	stopped := make(chan struct{})
	proc.AddShutdownListener(func() { close(stopped) })
	interrupted := false
	s.Routes.Use(func(next http.HandlerFunc) http.HandlerFunc {
		if !interrupted {
			interrupted = true
			if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
				t.Fatal(err)
			}
			<-stopped
		}
		return next
	})
	if err := s.Serve(ctx); !errors.Is(err, context.Canceled) || !interrupted {
		t.Fatal("listener started after shutdown", err)
	}
}
