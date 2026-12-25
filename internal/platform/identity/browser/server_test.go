package browser_test

import (
	"context"
	"crypto/x509"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/rest"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
)

func TestClosedByDefault(t *testing.T) {
	issuer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("unexpected request to issuer before authentication")
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer issuer.Close()
	roots := x509.NewCertPool()
	roots.AddCert(issuer.Certificate())
	trust, err := identity.NewTrust(identity.Config{
		Issuer: issuer.URL + "/realms/test", Roots: roots, MaxAge: time.Minute, RefreshInterval: time.Second,
		Timeout: time.Second, MaxBytes: 65536,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer trust.Close()
	pool, err := pgxpool.New(t.Context(), "postgres://localhost:1/test?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	accounts := func(context.Context, browser.AccountQuery) (uuid.UUID, error) {
		t.Fatal("account lookup before authentication")
		return uuid.Nil(), nil
	}
	cfg := browser.Config{
		Origin: "https://accounts.example", ClientID: "accounts", Audience: "api",
		ClientSecret: "test-secret", Scope: "read",
		ActiveKey: "k", Keys: map[string][]byte{"k": make([]byte, 32)},
		AttemptTTL: time.Minute, IdleTTL: time.Hour, AbsoluteTTL: time.Hour, RefreshTimeout: time.Second,
	}
	for _, invalid := range []func(*browser.Config){
		func(c *browser.Config) { c.ClientSecret = "" },
		func(c *browser.Config) { c.ClientID = "" },
		func(c *browser.Config) { c.Audience = "" },
		func(c *browser.Config) { c.Scope = "offline_access" },
		func(c *browser.Config) { c.Origin = "https://accounts.example/callback" },
		func(c *browser.Config) { c.Origin = "http://accounts.example" },
		func(c *browser.Config) { c.ActiveKey = "retired" },
		func(c *browser.Config) { c.Keys = map[string][]byte{"k": {1}} },
		func(c *browser.Config) { c.AbsoluteTTL = time.Second },
		func(c *browser.Config) { c.AttemptTTL = 0 },
		func(c *browser.Config) { c.RefreshTimeout = 0 },
	} {
		bad := cfg
		invalid(&bad)
		if _, err := browser.New(bad, trust, pool, accounts); err == nil {
			t.Fatal("accepted incomplete configuration")
		}
	}
	auth, err := browser.New(cfg, trust, pool, accounts)
	if err != nil {
		t.Fatal(err)
	}
	server, err := web.New("account", local.Config{Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 1000, MaxConcurrent: 4, MaxBytes: 4096}, nil)
	if err != nil {
		t.Fatal(err)
	}
	auth.Register(server.Routes)
	server.Routes.AddRoute(rest.Route{Method: "GET", Path: "/new", Handler: func(http.ResponseWriter, *http.Request) { t.Fatal("unprotected route") }})
	h, err := rest.NewServerless(server.Routes)
	if err != nil {
		t.Fatal(err)
	}
	for endpoint, want := range map[string]int{"/new": 401, "/auth/session": 401, "/auth/callback": 400, "/auth/login?return=https://other.example": 400, "/livez": 200, "/readyz": 200} {
		w := httptest.NewRecorder()
		r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, endpoint, http.NoBody)
		r.Header.Set("X-User", "admin")
		h.Serve(w, r)
		if w.Code != want || w.Header().Get("Location") != "" {
			t.Errorf("%s returned %d, want %d", endpoint, w.Code, want)
		}
	}
}

func TestZeroBrowserServerFailsClosed(t *testing.T) {
	if err := browser.PruneSessions(t.Context(), nil); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("PruneSessions(nil) = %v, want ErrUnavailable", err)
	}
	if err := browser.PruneAttempts(t.Context(), nil); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("PruneAttempts(nil) = %v, want ErrUnavailable", err)
	}
	pool, err := pgxpool.New(t.Context(), "postgres://localhost:1/test?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := browser.PruneSessions(canceled, pool); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled PruneSessions = %v, want context.Canceled", err)
	}
	if err := browser.PruneAttempts(canceled, pool); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled PruneAttempts = %v, want context.Canceled", err)
	}
	depCfg, err := pgxpool.ParseConfig("postgres://localhost:1/test?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	depCfg.BeforeConnect = func(context.Context, *pgx.ConnConfig) error { return context.DeadlineExceeded }
	depPool, err := pgxpool.NewWithConfig(t.Context(), depCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer depPool.Close()
	if err := browser.PruneSessions(t.Context(), depPool); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("internal timeout PruneSessions = %v, want ErrUnavailable", err)
	}
	if err := browser.PruneAttempts(t.Context(), depPool); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("internal timeout PruneAttempts = %v, want ErrUnavailable", err)
	}
	if browser.Ready(t.Context(), nil) || browser.Ready(t.Context(), depPool) {
		t.Fatal("Ready must return false for nil or failing pool")
	}
	var zero browser.Server
	for _, tc := range []struct {
		name string
		auth *browser.Server
	}{
		{"zero", &zero},
		{"nil", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.auth.Register(nil)
			server, err := web.New("account", local.Config{Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 1000, MaxConcurrent: 4, MaxBytes: 4096}, nil)
			if err != nil {
				t.Fatal(err)
			}
			tc.auth.Register(server.Routes)
			server.Routes.AddRoute(rest.Route{Method: "GET", Path: "/new", Handler: func(http.ResponseWriter, *http.Request) { t.Fatal("unprotected route") }})
			h, err := rest.NewServerless(server.Routes)
			if err != nil {
				t.Fatal(err)
			}
			for _, req := range []struct {
				method, path string
				want         int
			}{
				{http.MethodGet, "/livez", 200},
				{http.MethodGet, "/readyz", 200},
				{http.MethodGet, "/new", 503},
				{http.MethodGet, "/auth/login", 503},
				{http.MethodGet, "/auth/session", 503},
				{http.MethodPost, "/auth/logout", 503},
				{http.MethodPost, "/auth/logout/sso", 503},
				{http.MethodPost, "/auth/backchannel-logout", 503},
			} {
				w := httptest.NewRecorder()
				r := httptest.NewRequestWithContext(t.Context(), req.method, req.path, http.NoBody)
				h.Serve(w, r)
				if w.Code != req.want {
					t.Errorf("%s %s returned %d, want %d", req.method, req.path, w.Code, req.want)
				}
			}
		})
	}
}
