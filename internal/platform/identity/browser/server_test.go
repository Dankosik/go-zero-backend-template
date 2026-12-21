package browser_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/identity/identitytest"
	"example.com/backend/internal/platform/local"
	"example.com/backend/internal/platform/web"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/rest"
)

func TestClosedByDefault(t *testing.T) {
	p := identitytest.New(t, "accounts", "api", "read")
	trust, err := identity.NewTrust(identity.Config{
		Issuer: p.Issuer, Roots: p.Roots, MaxAge: time.Minute, RefreshInterval: time.Second,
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
	accounts := func(context.Context, string, string, bool) (uuid.UUID, error) {
		t.Fatal("account lookup before authentication")
		return uuid.Nil, nil
	}
	cfg := browser.Config{
		Origin: "https://accounts.example", ClientID: "accounts", Audience: "api",
		ClientSecret: identitytest.Secret, Scope: "read",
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
	auth.Register(server)
	server.AddRoute(rest.Route{Method: "GET", Path: "/new", Handler: func(http.ResponseWriter, *http.Request) { t.Fatal("unprotected route") }})
	h, err := rest.NewServerless(server)
	if err != nil {
		t.Fatal(err)
	}
	for endpoint, want := range map[string]int{"/new": 401, "/auth/session": 401, "/auth/callback": 400, "/auth/login?return=https://other.example": 400, "/livez": 200, "/readyz": 200} {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, endpoint, nil)
		r.Header.Set("X-User", "admin")
		h.Serve(w, r)
		if w.Code != want || w.Header().Get("Location") != "" {
			t.Errorf("%s returned %d, want %d", endpoint, w.Code, want)
		}
	}
}
