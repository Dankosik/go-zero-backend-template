//go:build integration

package authentication_test

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json/v2"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	identity "example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/browser"
	identitytest "example.com/backend/tests/fixtures/oidc"
)

func (s authSuite) testCallbackBindsOneAttemptToOneBrowser(t *testing.T) {
	f := s.setup(t)
	expect(t, f.api, get("/auth/login?return_to=https://outside.invalid"), 400)
	cases := []struct {
		name         string
		subject      string
		mutateLoc    func(t *testing.T, loc string) string
		mutateCall   func(t *testing.T, f *fixture, cb string, binding *http.Cookie) (string, *http.Cookie)
		wantStatus   int
		wantExchange int
	}{
		{
			name: "state",
			mutateCall: func(t *testing.T, _ *fixture, cb string, b *http.Cookie) (string, *http.Cookie) {
				return change(t, cb, "state", "wrong-state"), b
			},
			wantStatus:   http.StatusBadRequest,
			wantExchange: 0,
		},
		{
			name: "issuer",
			mutateCall: func(t *testing.T, _ *fixture, cb string, b *http.Cookie) (string, *http.Cookie) {
				return change(t, cb, "iss", "https://outside.invalid/realms/test"), b
			},
			wantStatus:   http.StatusBadRequest,
			wantExchange: 0,
		},
		{
			name: "duplicate-code",
			mutateCall: func(_ *testing.T, _ *fixture, cb string, b *http.Cookie) (string, *http.Cookie) {
				return cb + "&code=second", b
			},
			wantStatus:   http.StatusBadRequest,
			wantExchange: 0,
		},
		{
			name: "host",
			mutateCall: func(_ *testing.T, _ *fixture, cb string, b *http.Cookie) (string, *http.Cookie) {
				return strings.Replace(cb, origin, "https://outside.invalid", 1), b
			},
			wantStatus:   http.StatusBadRequest,
			wantExchange: 0,
		},
		{
			name: "scheme",
			mutateCall: func(_ *testing.T, _ *fixture, cb string, b *http.Cookie) (string, *http.Cookie) {
				return strings.Replace(cb, "https://", "http://", 1), b
			},
			wantStatus:   http.StatusBadRequest,
			wantExchange: 0,
		},
		{
			name: "path",
			mutateCall: func(_ *testing.T, _ *fixture, cb string, b *http.Cookie) (string, *http.Cookie) {
				return strings.Replace(cb, "/auth/callback", "/auth/../auth/callback", 1), b
			},
			wantStatus:   http.StatusBadRequest,
			wantExchange: 0,
		},
		{
			name: "binding",
			mutateCall: func(t *testing.T, f *fixture, cb string, _ *http.Cookie) (string, *http.Cookie) {
				_, other := begin(t, f.api)
				return cb, other
			},
			wantStatus:   http.StatusBadRequest,
			wantExchange: 0,
		},
		{
			name: "expired",
			mutateCall: func(_ *testing.T, f *fixture, cb string, b *http.Cookie) (string, *http.Cookie) {
				f.idp.Advance(2 * time.Minute)
				return cb, b
			},
			wantStatus:   http.StatusBadRequest,
			wantExchange: 0,
		},
		{
			name:         "nonce",
			mutateLoc:    func(t *testing.T, loc string) string { return change(t, loc, "nonce", "unrelated") },
			wantStatus:   http.StatusBadRequest,
			wantExchange: 1,
		},
		{
			name: "pkce",
			mutateLoc: func(t *testing.T, loc string) string {
				return change(t, loc, "code_challenge", strings.Repeat("x", 43))
			},
			wantStatus:   http.StatusBadRequest,
			wantExchange: 1,
		},
		{
			name: "subjects",
			mutateCall: func(t *testing.T, f *fixture, cb string, b *http.Cookie) (string, *http.Cookie) {
				f.idp.ChangeAccessSubject(parse(t, cb).Query().Get("code"), "other")
				return cb, b
			},
			wantStatus:   http.StatusBadRequest,
			wantExchange: 1,
		},
		{
			name: "sids",
			mutateCall: func(t *testing.T, f *fixture, cb string, b *http.Cookie) (string, *http.Cookie) {
				f.idp.ChangeAccessSID(parse(t, cb).Query().Get("code"), "other-sid")
				return cb, b
			},
			wantStatus:   http.StatusBadRequest,
			wantExchange: 1,
		},
		{
			name: "missing-scope",
			mutateCall: func(t *testing.T, f *fixture, cb string, b *http.Cookie) (string, *http.Cookie) {
				f.idp.ChangeAccessScope(parse(t, cb).Query().Get("code"), "openid")
				return cb, b
			},
			wantStatus:   http.StatusForbidden,
			wantExchange: 1,
		},
		{
			name:         "unknown",
			subject:      "new-customer",
			wantStatus:   http.StatusForbidden,
			wantExchange: 1,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			location, binding := begin(t, f.api)
			if tc.mutateLoc != nil {
				location = tc.mutateLoc(t, location)
			}
			subject := tc.subject
			if subject == "" {
				subject = "employee"
			}
			callback := f.idp.Authorize(t, location, subject, "device-a")
			if tc.mutateCall != nil {
				callback, binding = tc.mutateCall(t, f, callback, binding)
			}
			before := f.idp.Exchanges()
			expect(t, f.api, get(callback, binding), tc.wantStatus)
			if f.idp.Exchanges() != before+tc.wantExchange {
				t.Errorf("authorization code exchanges = %d, want %d", f.idp.Exchanges()-before, tc.wantExchange)
			}
			f.count(t, "SELECT count(*) FROM identity_sessions", 0)
			f.count(t, "SELECT count(*) FROM employees", 1)
		})
	}
}

func (s authSuite) testNewLoginSupersedesOutstandingBrowserAttempt(t *testing.T) {
	f := s.setup(t)
	f.exec(t, "INSERT INTO employees VALUES (gen_random_uuid(),$1,'other')", f.idp.Issuer)
	location, old := begin(t, f.api)
	stale := f.idp.Authorize(t, location, "other", "old-tab")
	location, active := begin(t, f.api, old)
	current := f.idp.Authorize(t, location, "employee", "current")
	expect(t, f.api, get(stale, active), 400)
	w := expect(t, f.api, get(current, active), 303)
	if f.idp.Exchanges() != 1 {
		t.Fatal("superseded attempt consumed a code")
	}
	checkSession(t, f.api, cookie(t, w, http.SameSiteStrictMode))
}

func (s authSuite) testConcurrentCallbacksConsumeCodeOnceAcrossReplicas(t *testing.T) {
	f := s.setup(t)
	peer := f.replica(t)
	location, binding := begin(t, f.api)
	callback := f.idp.Authorize(t, location, "employee", "device-a")
	start := make(chan struct{})
	apis := []http.Handler{f.api, peer}
	responses := make([]*httptest.ResponseRecorder, len(apis))
	var wg sync.WaitGroup
	for i, api := range apis {
		wg.Go(func() {
			<-start
			responses[i] = send(api, get(callback, binding))
		})
	}
	close(start)
	wg.Wait()
	first, second := responses[0], responses[1]
	if first.Code == 400 {
		first, second = second, first
	}
	if first.Code != 303 || second.Code != 400 {
		t.Fatalf("concurrent callbacks returned %d and %d", first.Code, second.Code)
	}
	c := cookie(t, first, http.SameSiteStrictMode)
	expect(t, peer, get(callback, binding), 400)
	f.count(t, "SELECT count(*) FROM identity_sessions", 1)
	checkSession(t, peer, c)
}

func (s authSuite) testStaleTabCannotReplaceNewSession(t *testing.T) {
	f := s.setup(t)
	f.exec(t, "INSERT INTO employees VALUES (gen_random_uuid(),$1,'other')", f.idp.Issuer)
	original := f.login(t, "initial")
	location, _ := begin(t, f.api, original)
	stale := f.idp.Authorize(t, location, "other", "old-tab")
	current := f.login(t, "current", original)
	if current.Value == original.Value {
		t.Fatal("reused session identifier after login")
	}
	expect(t, f.api, get(session, original), 401)
	expect(t, f.api, get(stale, current), 400)
	f.count(t, "SELECT count(*) FROM identity_sessions", 1)
	checkSession(t, f.replica(t), current)
}

func (s authSuite) testSessionRechecksEmployeeMapping(t *testing.T) {
	f := s.setup(t)
	c := f.login(t, "device-a")
	checkSession(t, f.api, c)
	f.exec(t, "UPDATE employees SET account_id=gen_random_uuid()")
	expect(t, f.api, get(session, c), 403)
	expect(t, f.api, post(confirm, c, `{"value":5}`), 403)
	f.exec(t, "DELETE FROM employees")
	expect(t, f.api, get(session, c), 403)
	f.count(t, "SELECT count(*) FROM confirmations", 0)
	f.count(t, "SELECT count(*) FROM employees", 0)
}

func (s authSuite) testCrossOriginProtectionAndUnambiguousCredentials(t *testing.T) {
	f := s.setup(t)
	expect(t, f.api, get(session), 401)
	const body = `{"value":5}`
	expect(t, f.api, post(confirm, nil, body), 401)
	c := f.login(t, "device-a")
	peer := f.replica(t)
	checkSession(t, peer, c)
	other := f.login(t, "device-b")
	checkSession(t, peer, other)

	for _, path := range []string{confirm, logout, sso} {
		for _, bad := range []string{"missing-both", "null", "foreign", "http-downgrade", "duplicate-origin", "cross-site", "same-site", "duplicate-sfs"} {
			t.Run(path+"/"+bad, func(t *testing.T) {
				r := post(path, c, "")
				if path == confirm {
					r = post(path, c, body)
				}
				switch bad {
				case "missing-both":
					r.Header.Del("Origin")
					r.Header.Del("Sec-Fetch-Site")
				case "null":
					r.Header.Set("Origin", "null")
				case "foreign":
					r.Header.Set("Origin", origin+".invalid")
				case "http-downgrade":
					r.Header.Set("Origin", strings.Replace(origin, "https://", "http://", 1))
					r.Header.Del("Sec-Fetch-Site")
				case "duplicate-origin":
					r.Header.Add("Origin", origin)
				case "cross-site":
					r.Header.Set("Sec-Fetch-Site", "cross-site")
				case "same-site":
					r.Header.Set("Sec-Fetch-Site", "same-site")
					r.Header.Del("Origin")
				case "duplicate-sfs":
					r.Header.Add("Sec-Fetch-Site", "same-origin")
				}
				expect(t, peer, r, 403)
			})
		}
	}

	for _, r := range []*http.Request{get(session, c), post(confirm, c, body)} {
		r.Header.Set("Authorization", "Bearer "+f.idp.Latest().Access)
		expect(t, peer, r, 401)
	}
	expect(t, peer, get(session, c, c), 401)
	dupCookie := post(confirm, c, body)
	dupCookie.AddCookie(other)
	expect(t, peer, dupCookie, 401)

	for _, invalid := range []string{`{"value":5,"accountId":"spoof"}`, `{"value":null}`, `{}`} {
		expect(t, peer, post(confirm, c, invalid), 400)
	}
	f.count(t, "SELECT count(*) FROM confirmations", 0)

	// Origin alone (legacy browser without Sec-Fetch-Site) is allowed when matching cfg.Origin.
	originOnly := post(confirm, c, body)
	originOnly.Header.Del("Sec-Fetch-Site")
	expect(t, peer, originOnly, 200)

	// Sec-Fetch-Site: same-origin alone (without Origin) is allowed.
	sfsOnly := post(confirm, c, body)
	sfsOnly.Header.Del("Origin")
	w := expect(t, peer, sfsOnly, 200)
	var result struct {
		Account string `json:"accountId"`
		Value   int    `json:"value"`
	}
	if json.Unmarshal(w.Body.Bytes(), &result, json.RejectUnknownMembers(true)) != nil || result.Account != account || result.Value != 5 {
		t.Fatal("unexpected confirmation response")
	}
	f.count(t, "SELECT count(*) FROM confirmations WHERE value=5 AND account_id='"+account+"'", 2)
}

func (s authSuite) testCallbackReturns503OnProviderOrAccountLookupOutage(t *testing.T) {
	t.Run("provider-outage", func(t *testing.T) {
		f := s.setup(t)
		location, binding := begin(t, f.api)
		callback := f.idp.Authorize(t, location, "employee", "device-a")
		f.idp.Down(true)
		defer f.idp.Down(false)
		expect(t, f.api, get(callback, binding), 503)
		f.count(t, "SELECT count(*) FROM identity_sessions", 0)
	})
	t.Run("accounts-outage", func(t *testing.T) {
		f := s.setup(t)
		location, binding := begin(t, f.api)
		callback := f.idp.Authorize(t, location, "employee", "device-a")
		f.exec(t, "ALTER TABLE employees RENAME TO employees_offline")
		t.Cleanup(func() {
			cleanCtx, cancel := cleanupContext(t)
			defer cancel()
			_, _ = f.pool.Exec(cleanCtx, "ALTER TABLE employees_offline RENAME TO employees")
		})
		expect(t, f.api, get(callback, binding), 503)
		f.count(t, "SELECT count(*) FROM identity_sessions", 0)
	})
}

func (s authSuite) testBrowser503ClosesUnreadRequestBodyOverTCP(t *testing.T) {
	f := s.setup(t)
	c := f.login(t, "device-a")
	srv := httptest.NewTestServer(t, f.api)
	srv.Start()
	client := srv.Client()

	f.exec(t, "ALTER TABLE identity_sessions RENAME TO sessions_offline")
	t.Cleanup(func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		_, _ = f.pool.Exec(cleanCtx, "ALTER TABLE IF EXISTS sessions_offline RENAME TO identity_sessions")
	})

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+confirm, strings.NewReader(`{"value":5}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Origin", origin)
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	req.Header.Set("Content-Type", "application/json")
	req.AddCookie(c)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable || !resp.Close {
		t.Fatalf("POST 503 returned status=%d close=%v, want 503 with Connection: close", resp.StatusCode, resp.Close)
	}
	var problem struct {
		Status int    `json:"status"`
		Code   string `json:"code"`
	}
	if json.Unmarshal(body, &problem) != nil || problem.Status != http.StatusServiceUnavailable || problem.Code != "dependency_unavailable" {
		t.Fatalf("unexpected 503 problem body %q", string(body))
	}

	getReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+session, http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	getReq.AddCookie(c)
	getResp, err := client.Do(getReq)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, getResp.Body)
	_ = getResp.Body.Close()
	if getResp.StatusCode != http.StatusServiceUnavailable || getResp.Close {
		t.Fatalf("GET 503 returned status=%d close=%v, want 503 keeping connection open", getResp.StatusCode, getResp.Close)
	}
}

func (s authSuite) testBrowserRouteReturnsWithout503OrUnavailableLogOnCanceledContext(t *testing.T) {
	f := s.setup(t)
	c := f.login(t, "device-a")
	logs := captureLogs(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	r := get(session, c).WithContext(ctx)
	w := send(f.api, r)
	if w.Code != http.StatusInternalServerError {
		t.Fatalf("canceled browser route returned %d, want 500", w.Code)
	}
	if strings.Contains(logs.String(), `"outcome":"unavailable"`) {
		t.Fatalf("canceled request logged unavailable: %s", logs.String())
	}
}

func (s authSuite) testCallbackRejectsNonBearerTokenType(t *testing.T) {
	pool := identitytest.Pool(t, s.dsn)
	identitytest.Apply(t, pool,
		"internal/platform/identity/browser/schema.sql",
		"examples/browser-confirm/migrations/00001_browser_confirm.sql")
	idp := identitytest.New(t, "invitations-web", "invitations-api", "invitations.write")
	var tokenType atomic.Pointer[string]
	tokenType.Store(new("MAC"))
	proxy := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := httptest.NewRecorder()
		idp.ServeHTTP(rec, r)
		maps.Copy(w.Header(), rec.Header())
		if r.URL.Path == "/realms/test/protocol/openid-connect/token" && rec.Code == http.StatusOK {
			var tokens identitytest.Tokens
			if err := json.Unmarshal(rec.Body.Bytes(), &tokens); err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			tokens.Type = *tokenType.Load()
			w.WriteHeader(rec.Code)
			_ = json.MarshalWrite(w, tokens)
			return
		}
		w.WriteHeader(rec.Code)
		_, _ = w.Write(rec.Body.Bytes())
	}))
	proxy.StartTLS()
	idp.Issuer = proxy.URL + "/realms/test"
	idp.Roots = x509.NewCertPool()
	idp.Roots.AddCert(proxy.Certificate())

	f := &fixture{pool: pool, idp: idp, cfg: browser.Config{
		Origin: origin, ClientID: "invitations-web", Audience: "invitations-api",
		Scope: "invitations.write", ClientSecret: identitytest.Secret, Now: idp.Now,
		CookieKey:  bytes.Repeat([]byte{2}, 32),
		AttemptTTL: time.Minute, IdleTTL: 15 * time.Minute, AbsoluteTTL: time.Hour,
		TokenTimeout: time.Second,
	}}
	f.exec(t, "INSERT INTO employees(account_id,issuer,subject) VALUES ($1,$2,'employee')", account, idp.Issuer)
	f.api = f.replica(t)

	loc, binding := begin(t, f.api)
	cb := f.idp.Authorize(t, loc, "employee", "device-a")
	expect(t, f.api, get(cb, binding), http.StatusBadRequest)
	f.count(t, "SELECT count(*) FROM identity_sessions", 0)

	tokenType.Store(new("Bearer"))
	loc, binding = begin(t, f.api)
	cb = f.idp.Authorize(t, loc, "employee", "device-a")
	w := expect(t, f.api, get(cb, binding), http.StatusSeeOther)
	checkSession(t, f.api, cookie(t, w, http.SameSiteStrictMode))
}

func (s authSuite) testNonKeycloakOIDCDiscoveryMultiAlgAndClockSkew(t *testing.T) {
	for _, tc := range []struct {
		name     string
		basePath string
		setKey   func(testing.TB, *identitytest.Provider)
	}{
		{"es256_tenant_v2", "/tenant/v2", func(t testing.TB, p *identitytest.Provider) { t.Helper(); p.UseECDSAKey(t) }},
		{"eddsa_root_path", "", func(t testing.TB, p *identitytest.Provider) { t.Helper(); p.UseEdDSAKey(t) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			idp := identitytest.NewAt(t, tc.basePath, "invitations-web", "invitations-api", "invitations.write")
			tc.setKey(t, idp)
			f := s.setupProvider(t, idp)
			c := f.login(t, "device-a")
			checkSession(t, f.api, c)
			expect(t, f.api, post(confirm, c, `{"value":7}`), http.StatusOK)
			trust := f.trust(t, func(cfg *identity.Config) { cfg.ClockSkew = 20 * time.Second })
			skewed := idp.SignAccess(t, map[string]any{
				"sub": "employee", "exp": idp.Now().Add(-15 * time.Second).Unix(),
			})
			if _, err := trust.Access(t.Context(), skewed, identity.Profile{ClientID: "invitations-web", Audience: "invitations-api"}); err != nil {
				t.Fatalf("token within 20s ClockSkew rejected: %v", err)
			}
			expired := idp.SignAccess(t, map[string]any{
				"sub": "employee", "exp": idp.Now().Add(-25 * time.Second).Unix(),
			})
			if _, err := trust.Access(t.Context(), expired, identity.Profile{ClientID: "invitations-web", Audience: "invitations-api"}); err == nil {
				t.Fatal("token beyond 20s ClockSkew accepted")
			}
		})
	}
}

func (s authSuite) testCookieKeyRotationAcrossReplicas(t *testing.T) {
	f := s.setup(t)
	k1 := bytes.Repeat([]byte{1}, 32)
	k2 := bytes.Repeat([]byte{2}, 32)

	loc, binding := begin(t, f.api)
	cb := f.idp.Authorize(t, loc, "employee", "device-a")

	// Replica with new primary key k2 and fallback k1 accepts in-flight k1 cookie.
	f.cfg.CookieKey = k2
	f.cfg.CookieKeys = [][]byte{k1}
	rotated := f.replica(t)
	w := expect(t, rotated, get(cb, binding), http.StatusSeeOther)
	checkSession(t, rotated, cookie(t, w, http.SameSiteStrictMode))

	// Replica with k1 retired rejects cookies sealed under k1.
	locOld, bindingOld := begin(t, f.api)
	cbOld := f.idp.Authorize(t, locOld, "employee", "device-b")
	f.cfg.CookieKey = k2
	f.cfg.CookieKeys = nil
	retired := f.replica(t)
	expect(t, retired, get(cbOld, bindingOld), http.StatusBadRequest)
}
