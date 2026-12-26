package browser_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	identity "example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/postgres/postgrestest"
	local "example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
)

func TestClosedByDefault(t *testing.T) {
	trust := bearertest.NewTrustServer(t, func(w http.ResponseWriter, _ *http.Request) {
		t.Error("unexpected request to issuer before authentication")
		w.WriteHeader(http.StatusBadRequest)
	}, func(c *identity.Config) {
		c.MaxAge = time.Minute
		c.RefreshInterval = time.Second
	})
	pool := postgrestest.UnreachablePool(t)
	accounts := func(context.Context, browser.AccountQuery) (uuid.UUID, error) {
		t.Fatal("account lookup before authentication")
		return uuid.Nil(), nil
	}
	cookieKey := bytes.Repeat([]byte{0x42}, 32)
	cfg := browser.Config{
		Origin: "https://accounts.example", ClientID: "accounts", Audience: "api",
		ClientSecret: "test-secret", Scope: "read",
		CookieKey:  cookieKey,
		AttemptTTL: time.Minute, IdleTTL: time.Hour, AbsoluteTTL: time.Hour, TokenTimeout: time.Second,
	}
	for _, invalid := range []func(*browser.Config){
		func(c *browser.Config) { c.Scope = "" },
		func(c *browser.Config) { c.Scope = "offline_access" },
		func(c *browser.Config) { c.Scope = "openid" },
		func(c *browser.Config) { c.Origin = "http://accounts.example" },
		func(c *browser.Config) { c.Origin = "https://APP.EXAMPLE.TEST" },
		func(c *browser.Config) { c.Origin = "https://app.example.test:0443" },
		func(c *browser.Config) { c.Origin = "https://app.example.test:00443" },
		func(c *browser.Config) { c.Origin = "https://[2001:DB8::1]:8443" },
		func(c *browser.Config) { c.Origin = "https://app.example.test:0" },
		func(c *browser.Config) { c.Origin = "https://app.example.test:70000" },
		func(c *browser.Config) { c.Origin = "https://app.example.test:" },
		func(c *browser.Config) { c.Origin = "https://[0:0::1]:8443" },
		func(c *browser.Config) { c.Origin = "https://0.0.0.0" },
		func(c *browser.Config) { c.Origin = "https://bad_host" },
		func(c *browser.Config) { c.Origin = "https://app.example.test." },
		func(c *browser.Config) { c.CookieKey = nil; c.CookieKeys = nil },
		func(c *browser.Config) { c.CookieKey = []byte{1} },
		func(c *browser.Config) { c.CookieKeys = [][]byte{{1}} },
	} {
		bad := cfg
		invalid(&bad)
		if _, err := browser.New(bad, trust, pool, accounts); !errors.Is(err, identity.ErrConfig) {
			t.Errorf("accepted or misclassified invalid configuration %+v: got %v, want identity.ErrConfig", bad, err)
		}
	}
	for _, tc := range []struct {
		field string
		edit  func(*browser.Config)
	}{
		{"ClientID", func(c *browser.Config) { c.ClientID = "" }},
		{"Origin", func(c *browser.Config) { c.Origin = "https://accounts.example/callback" }},
		{"ClientSecret", func(c *browser.Config) { c.ClientSecret = "" }},
		{"Audience", func(c *browser.Config) { c.Audience = "" }},
		{"AttemptTTL", func(c *browser.Config) { c.AttemptTTL = 0 }},
		{"IdleTTL", func(c *browser.Config) { c.IdleTTL = 0 }},
		{"AbsoluteTTL >= IdleTTL", func(c *browser.Config) { c.AbsoluteTTL = time.Second }},
		{"TokenTimeout", func(c *browser.Config) { c.TokenTimeout = -time.Second }},
	} {
		t.Run("config/"+tc.field, func(t *testing.T) {
			bad := cfg
			tc.edit(&bad)
			if _, err := browser.New(bad, trust, pool, accounts); !errors.Is(err, identity.ErrConfig) ||
				!strings.Contains(err.Error(), tc.field) || strings.Contains(err.Error(), cfg.ClientSecret) {
				t.Fatalf("New error = %v, want identity.ErrConfig naming %s with redacted values", err, tc.field)
			}
		})
	}
	for _, tc := range []struct {
		name        string
		trust       *identity.Trust
		pool        *pgxpool.Pool
		accounts    browser.Accounts
		requirement string
	}{
		{"nil_trust", nil, pool, accounts, "requires trust"},
		{"missing_dependencies", nil, nil, nil, "requires trust"},
		{"zero_trust", &identity.Trust{}, pool, accounts, "requires trust"},
		{"nil_pool", trust, nil, accounts, "requires a PostgreSQL pool"},
		{"nil_accounts", trust, pool, nil, "requires an account resolver"},
	} {
		t.Run("dependencies/"+tc.name, func(t *testing.T) {
			_, err := browser.New(cfg, tc.trust, tc.pool, tc.accounts)
			if !errors.Is(err, identity.ErrConfig) || !strings.Contains(err.Error(), tc.requirement) {
				t.Fatalf("New = %v, want identity.ErrConfig naming requirement %q", err, tc.requirement)
			}
		})
	}
	for _, validOrigin := range []string{
		"https://app.example.test",
		"https://app.example.test:8443",
		"https://[::1]:8443",
	} {
		okCfg := cfg
		okCfg.Origin = validOrigin
		if _, err := browser.New(okCfg, trust, pool, accounts); err != nil {
			t.Errorf("rejected valid origin %q: %v", validOrigin, err)
		}
	}
	oidcOnly := cfg
	oidcOnly.Audience, oidcOnly.Scope, oidcOnly.TokenTimeout = "", "", 0
	oidcOnly.CookieKey, oidcOnly.CookieKeys = nil, [][]byte{cookieKey}
	if _, err := browser.New(oidcOnly, trust, pool, accounts); err != nil {
		t.Errorf("rejected OIDC-only config with CookieKeys and default TokenTimeout: %v", err)
	}

	auth, err := browser.New(cfg, trust, pool, accounts)
	if err != nil {
		t.Fatal(err)
	}
	wantBasic := base64.StdEncoding.EncodeToString([]byte(url.QueryEscape(cfg.ClientID) + ":" + url.QueryEscape(cfg.ClientSecret)))
	formatted := fmt.Sprintf("%v %+v %#v %v %+v %#v", auth, auth, auth, *auth, *auth, *auth)
	if strings.Contains(fmt.Sprintf("%v %+v %#v", cfg, cfg, cfg), cfg.ClientSecret) {
		t.Fatal("browser config leaked secret in formatting")
	}
	for _, sensitive := range []string{cfg.ClientSecret, wantBasic} {
		if strings.Contains(formatted, sensitive) {
			t.Fatalf("Server formatting exposed sensitive credential %q: %s", sensitive, formatted)
		}
	}
	wantFormatted := "[redacted] [redacted] browser.Server{[redacted]} [redacted] [redacted] browser.Server{[redacted]}"
	if formatted != wantFormatted {
		t.Fatalf("Server formatting = %q, want %q", formatted, wantFormatted)
	}
	var logBuf bytes.Buffer
	var nilServer *browser.Server
	local.NewLogger(&logBuf).Info("browser_redaction",
		slog.Any("server", auth),
		slog.Any("nil_server", nilServer),
		slog.Any("config", cfg),
	)
	if !strings.Contains(logBuf.String(), `"server":"[redacted]"`) ||
		!strings.Contains(logBuf.String(), `"nil_server":"[redacted]"`) ||
		!strings.Contains(logBuf.String(), `"config":"[redacted]"`) ||
		strings.Contains(logBuf.String(), cfg.ClientSecret) ||
		strings.Contains(logBuf.String(), wantBasic) {
		t.Fatalf("browser slog redaction failed: %s", logBuf.String())
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /new", func(http.ResponseWriter, *http.Request) { t.Fatal("unprotected route") })
	mux.HandleFunc("POST /mutate", func(http.ResponseWriter, *http.Request) {
		t.Fatal("mutating route bypassed CSRF/origin check")
	})
	h, err := web.New(local.Config{Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 1000, MaxConcurrent: 4, MaxBytes: 4096}.Server(), auth.Handler(mux))
	if err != nil {
		t.Fatal(err)
	}
	for endpoint, want := range map[string]int{"/new": 401, "/auth/session": 401, "/auth/callback": 400, "/auth/login?return=https://other.example": 400, "/livez": 200, "/readyz": 200} {
		w := httptest.NewRecorder()
		r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, endpoint, http.NoBody)
		r.Header.Set("X-User", "admin")
		h.ServeHTTP(w, r)
		if w.Code != want || w.Header().Get("Location") != "" {
			t.Errorf("%s returned %d, want %d", endpoint, w.Code, want)
		}
	}

	for _, tc := range []struct {
		name   string
		method string
		target string
		edit   func(*http.Request)
		want   int
	}{
		{
			name:   "callback_wrong_host",
			method: http.MethodGet,
			target: "https://evil.example/auth/callback",
			want:   http.StatusBadRequest,
		},
		{
			name:   "signed_out_wrong_host",
			method: http.MethodGet,
			target: "https://evil.example/auth/signed-out",
			want:   http.StatusBadRequest,
		},
		{
			name:   "login_path_traversal",
			method: http.MethodGet,
			target: "https://accounts.example/a/../auth/login",
			want:   http.StatusBadRequest,
		},
		{
			name:   "login_percent_encoded_bypass",
			method: http.MethodGet,
			target: "https://accounts.example/%61uth/login",
			want:   http.StatusBadRequest,
		},
		{
			name:   "ambiguous_cookie_and_bearer",
			method: http.MethodGet,
			target: "https://accounts.example/new",
			edit: func(r *http.Request) {
				r.AddCookie(&http.Cookie{Name: identity.SessionCookie, Value: "sess-1"})
				r.Header.Set("Authorization", "Bearer tok")
			},
			want: http.StatusUnauthorized,
		},
		{
			name:   "duplicate_session_cookie",
			method: http.MethodGet,
			target: "https://accounts.example/new",
			edit: func(r *http.Request) {
				r.AddCookie(&http.Cookie{Name: identity.SessionCookie, Value: "sess-1"})
				r.AddCookie(&http.Cookie{Name: identity.SessionCookie, Value: "sess-2"})
			},
			want: http.StatusUnauthorized,
		},
		{
			name:   "post_missing_origin_and_fetch_site",
			method: http.MethodPost,
			target: "https://accounts.example/mutate",
			edit: func(r *http.Request) {
				r.AddCookie(&http.Cookie{Name: identity.SessionCookie, Value: "sess-1"})
			},
			want: http.StatusForbidden,
		},
		{
			name:   "post_cross_origin",
			method: http.MethodPost,
			target: "https://accounts.example/mutate",
			edit: func(r *http.Request) {
				r.AddCookie(&http.Cookie{Name: identity.SessionCookie, Value: "sess-1"})
				r.Header.Set("Origin", "https://evil.example")
			},
			want: http.StatusForbidden,
		},
		{
			name:   "post_http_origin_downgrade",
			method: http.MethodPost,
			target: "https://accounts.example/mutate",
			edit: func(r *http.Request) {
				r.AddCookie(&http.Cookie{Name: identity.SessionCookie, Value: "sess-1"})
				r.Header.Set("Origin", "http://accounts.example")
			},
			want: http.StatusForbidden,
		},
		{
			name:   "post_cross_site_fetch_header",
			method: http.MethodPost,
			target: "https://accounts.example/mutate",
			edit: func(r *http.Request) {
				r.AddCookie(&http.Cookie{Name: identity.SessionCookie, Value: "sess-1"})
				r.Header.Set("Origin", "https://accounts.example")
				r.Header.Set("Sec-Fetch-Site", "cross-site")
			},
			want: http.StatusForbidden,
		},
		{
			name:   "post_same_site_subdomain",
			method: http.MethodPost,
			target: "https://accounts.example/mutate",
			edit: func(r *http.Request) {
				r.AddCookie(&http.Cookie{Name: identity.SessionCookie, Value: "sess-1"})
				r.Header.Set("Sec-Fetch-Site", "same-site")
			},
			want: http.StatusForbidden,
		},
		{
			name:   "post_duplicate_origin",
			method: http.MethodPost,
			target: "https://accounts.example/mutate",
			edit: func(r *http.Request) {
				r.AddCookie(&http.Cookie{Name: identity.SessionCookie, Value: "sess-1"})
				r.Header.Add("Origin", "https://accounts.example")
				r.Header.Add("Origin", "https://accounts.example")
			},
			want: http.StatusForbidden,
		},
		{
			name:   "logout_missing_origin_and_fetch_site",
			method: http.MethodPost,
			target: "https://accounts.example/auth/logout",
			want:   http.StatusForbidden,
		},
		{
			name:   "logout_sso_cross_site",
			method: http.MethodPost,
			target: "https://accounts.example/auth/logout/sso",
			edit: func(r *http.Request) {
				r.Header.Set("Origin", "https://accounts.example")
				r.Header.Set("Sec-Fetch-Site", "cross-site")
			},
			want: http.StatusForbidden,
		},
	} {
		t.Run("routes/"+tc.name, func(t *testing.T) {
			r := httptest.NewRequestWithContext(t.Context(), tc.method, tc.target, http.NoBody)
			if tc.edit != nil {
				tc.edit(r)
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != tc.want {
				t.Fatalf("%s got HTTP %d, want %d", tc.name, w.Code, tc.want)
			}
			if w.Header().Get("Cache-Control") != "no-store" || w.Header().Get("Referrer-Policy") != "no-referrer" {
				t.Fatalf("%s missing security headers: %v", tc.name, w.Header())
			}
		})
	}
	if id, ok := browser.AccountID(t.Context()); ok || id != uuid.Nil() {
		t.Fatalf("empty context AccountID = (%v, %v), want (nil, false)", id, ok)
	}
}

func TestZeroBrowserServerFailsClosed(t *testing.T) {
	if err := browser.PruneSessions(t.Context(), nil); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("PruneSessions(nil) = %v, want ErrUnavailable", err)
	}
	pool := postgrestest.UnreachablePool(t)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := browser.PruneSessions(canceled, pool); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled PruneSessions = %v, want context.Canceled", err)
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
			mux := http.NewServeMux()
			mux.HandleFunc("GET /new", func(http.ResponseWriter, *http.Request) { t.Fatal("unprotected route") })
			h, err := web.New(local.Config{Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 1000, MaxConcurrent: 4, MaxBytes: 4096}.Server(), tc.auth.Handler(mux))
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
				h.ServeHTTP(w, r)
				if w.Code != req.want {
					t.Errorf("%s %s returned %d, want %d", req.method, req.path, w.Code, req.want)
				}
			}
		})
	}
}
