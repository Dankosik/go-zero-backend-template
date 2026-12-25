//go:build integration

package authentication_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json/v2"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/MicahParks/jwkset"
	"github.com/golang-jwt/jwt/v5"
	"github.com/zeromicro/go-zero/rest"

	"example.com/backend/examples/browser-confirm"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/safelog/safelogtest"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/fixtures/oidc"
)

func testCallbackBindsOneAttemptToOneBrowser(t *testing.T) {
	f := setup(t)
	expect(t, f.api, get("/auth/login?return_to=https://outside.invalid"), 400)
	for _, name := range []string{"state", "issuer", "duplicate-code", "host", "scheme", "path", "binding", "expired", "nonce", "pkce", "subjects", "sids", "missing-scope", "unknown"} {
		t.Run(name, func(t *testing.T) {
			location, binding := begin(t, f.api)
			subject := "employee"
			switch name {
			case "nonce":
				location = change(t, location, "nonce", "unrelated")
			case "pkce":
				location = change(t, location, "code_challenge", strings.Repeat("x", 43))
			case "unknown":
				subject = "new-customer"
			}
			callback := f.idp.Authorize(t, location, subject, "device-a")
			want := 400
			switch name {
			case "state":
				callback = change(t, callback, "state", "wrong-state")
			case "issuer":
				callback = change(t, callback, "iss", "https://outside.invalid/realms/test")
			case "duplicate-code":
				callback += "&code=second"
			case "host":
				callback = strings.Replace(callback, origin, "https://outside.invalid", 1)
			case "scheme":
				callback = strings.Replace(callback, "https://", "http://", 1)
			case "path":
				callback = strings.Replace(callback, "/auth/callback", "/auth/../auth/callback", 1)
			case "binding":
				_, binding = begin(t, f.api)
			case "expired":
				f.exec(t, "UPDATE identity_attempts SET expires_at=clock_timestamp()-interval '1 second'")
			case "subjects":
				f.idp.ChangeAccessSubject(parse(t, callback).Query().Get("code"), "other")
			case "sids":
				f.idp.ChangeAccessSID(parse(t, callback).Query().Get("code"), "other-sid")
			case "missing-scope":
				f.idp.ChangeAccessScope(parse(t, callback).Query().Get("code"), "openid")
				want = 403
			case "unknown":
				want = 403
			}
			before := f.idp.Exchanges()
			expect(t, f.api, get(callback, binding), want)
			switch name {
			case "nonce", "pkce", "subjects", "sids", "missing-scope", "unknown":
				before++
			}
			if f.idp.Exchanges() != before {
				t.Error("authorization code was exchanged at the wrong trust boundary")
			}
			f.count(t, "SELECT count(*) FROM identity_sessions", 0)
			f.count(t, "SELECT count(*) FROM employees", 1)
		})
	}
}

func testNewLoginSupersedesOutstandingBrowserAttempt(t *testing.T) {
	f := setup(t)
	f.exec(t, "INSERT INTO employees VALUES (gen_random_uuid(),$1,'other')", f.idp.Issuer)
	location, old := begin(t, f.api)
	stale := f.idp.Authorize(t, location, "other", "old-tab")
	location, active := begin(t, f.api, old)
	current := f.idp.Authorize(t, location, "employee", "current")
	expect(t, f.api, get(stale, active), 400)
	w := expect(t, f.api, get(current, active), 303)
	expect(t, f.replica(t), get(stale, old), 400)
	if f.idp.Exchanges() != 1 {
		t.Fatal("superseded attempt consumed a code")
	}
	csrf(t, f.api, cookie(t, w, http.SameSiteStrictMode))
}

func testNewLoginSupersedesCallbackDuringAccountLookup(t *testing.T) {
	f := setup(t)
	started := make(chan struct{})
	resume := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resume) })
	older, err := browser.New(f.cfg, f.trust(t), f.pool, func(ctx context.Context, _ browser.AccountQuery) (uuid.UUID, error) {
		close(started)
		select {
		case <-ctx.Done():
			return uuid.Nil(), ctx.Err()
		case <-resume:
			return uuid.New(), nil
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	s, err := web.New("previous", local.Config{Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 2000, MaxConcurrent: 4, MaxBytes: 4096}, nil)
	if err != nil {
		t.Fatal(err)
	}
	older.Register(s.Routes)
	router, err := rest.NewServerless(s.Routes)
	if err != nil {
		t.Fatal(err)
	}
	location, binding := begin(t, f.api)
	stale := f.idp.Authorize(t, location, "other", "old-tab")
	response := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		response <- send(http.HandlerFunc(router.Serve), get(stale, binding))
		close(response)
	}()
	defer func() {
		unblock()
		<-response
	}()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("older callback did not reach account lookup")
	}
	location, latest := begin(t, f.api, binding)
	callback := f.idp.Authorize(t, location, "employee", "new-tab")
	current := cookie(t, expect(t, f.api, get(callback, latest), 303), http.SameSiteStrictMode)
	unblock()
	if w := <-response; w.Code != 400 || w.Header().Get("Set-Cookie") != "" {
		t.Fatalf("superseded callback returned %d and could replace the new browser session", w.Code)
	}
	f.count(t, "SELECT count(*) FROM identity_sessions", 1)
	csrf(t, f.api, current)
}

func testConcurrentCallbacksConsumeCodeOnceAcrossReplicas(t *testing.T) {
	f := setup(t)
	peer := f.replica(t)
	location, binding := begin(t, f.api)
	callback := f.idp.Authorize(t, location, "employee", "device-a")
	start := make(chan struct{})
	done := make(chan *httptest.ResponseRecorder, 2)
	for _, api := range []http.Handler{f.api, peer} {
		go func() {
			<-start
			done <- send(api, get(callback, binding))
		}()
	}
	close(start)
	first, second := <-done, <-done
	if first.Code == 400 {
		first, second = second, first
	}
	if first.Code != 303 || second.Code != 400 || f.idp.Exchanges() != 1 {
		t.Fatalf("concurrent callbacks returned %d and %d after %d exchanges", first.Code, second.Code, f.idp.Exchanges())
	}
	c := cookie(t, first, http.SameSiteStrictMode)
	expect(t, peer, get(callback, binding), 400)
	if f.idp.Exchanges() != 1 {
		t.Fatal("sent a consumed code twice")
	}
	f.count(t, "SELECT count(*) FROM identity_sessions", 1)
	csrf(t, peer, c)
}

func testStaleTabCannotReplaceNewSession(t *testing.T) {
	f := setup(t)
	f.exec(t, "INSERT INTO employees VALUES (gen_random_uuid(),$1,'other')", f.idp.Issuer)
	original := f.login(t, "initial")
	location, old := begin(t, f.api, original)
	stale := f.idp.Authorize(t, location, "other", "old-tab")
	current := f.login(t, "current", original)
	if current.Value == original.Value {
		t.Fatal("reused session identifier after login")
	}
	expect(t, f.api, get(session, original), 401)
	expect(t, f.api, get(stale, current), 400)
	expect(t, f.api, get(stale, old), 400)
	f.count(t, "SELECT count(*) FROM identity_sessions", 1)
	csrf(t, f.replica(t), current)
}

func testSessionRechecksEmployeeMapping(t *testing.T) {
	f := setup(t)
	c := f.login(t, "device-a")
	token := csrf(t, f.api, c)
	f.exec(t, "UPDATE employees SET account_id=gen_random_uuid()")
	expect(t, f.api, get(session, c), 403)
	expect(t, f.api, post(confirm, c, token, `{"value":5}`), 403)
	f.exec(t, "DELETE FROM employees")
	expect(t, f.api, get(session, c), 403)
	f.count(t, "SELECT count(*) FROM confirmations", 0)
	f.count(t, "SELECT count(*) FROM employees", 0)
}

func testBrowserWriteRequiresUnambiguousCredentialsOriginAndSessionCSRF(t *testing.T) {
	f := setup(t)
	expect(t, f.api, get(session), 401)
	const body = `{"value":5}`
	expect(t, f.api, post(confirm, nil, "", body), 401)
	c := f.login(t, "device-a")
	token := csrf(t, f.api, c)
	peer := f.replica(t)
	if csrf(t, peer, c) != token {
		t.Fatal("session changed between replicas")
	}
	other := f.login(t, "device-b")
	otherToken := csrf(t, peer, other)
	for _, path := range []string{confirm, logout, sso} {
		for _, bad := range []string{"missing", "null", "foreign", "duplicate", "cross-site"} {
			t.Run(path+"/"+bad, func(t *testing.T) {
				r := post(path, c, "", "")
				if path == confirm {
					r = post(path, c, token, body)
				}
				switch bad {
				case "missing":
					r.Header.Del("Origin")
				case "null":
					r.Header.Set("Origin", "null")
				case "foreign":
					r.Header.Set("Origin", origin+".invalid")
				case "duplicate":
					r.Header.Add("Origin", origin)
				case "cross-site":
					r.Header.Set("Sec-Fetch-Site", "cross-site")
				}
				expect(t, peer, r, 403)
			})
		}
	}
	for _, r := range []*http.Request{get(session, c), post(confirm, c, token, body)} {
		r.Header.Set("Authorization", "Bearer "+f.idp.Latest().Access)
		expect(t, peer, r, 401)
	}
	expect(t, peer, get(session, c, c), 401)
	r := post(confirm, c, token, body)
	r.AddCookie(other)
	expect(t, peer, r, 401)
	expect(t, peer, post(confirm, c, "", body), 403)
	expect(t, peer, post(confirm, c, otherToken, body), 403)
	r = post(confirm, c, token, body)
	r.Header.Add("X-Csrf-Token", token)
	expect(t, peer, r, 403)
	for _, invalid := range []string{`{"value":5,"accountId":"spoof"}`, `{"value":null}`, `{}`} {
		expect(t, peer, post(confirm, c, token, invalid), 400)
	}
	f.count(t, "SELECT count(*) FROM confirmations", 0)
	w := expect(t, peer, post(confirm, c, token, body), 200)
	var result struct {
		Account string `json:"accountId"`
		Value   int    `json:"value"`
	}
	if json.Unmarshal(w.Body.Bytes(), &result, json.RejectUnknownMembers(true)) != nil || result.Account != account || result.Value != 5 {
		t.Fatal("unexpected confirmation response")
	}
	f.count(t, "SELECT count(*) FROM confirmations WHERE value=5 AND account_id='"+account+"'", 1)
}

func testCallbackReturns503OnProviderOrAccountLookupOutage(t *testing.T) {
	t.Run("provider-outage", func(t *testing.T) {
		f := setup(t)
		location, binding := begin(t, f.api)
		callback := f.idp.Authorize(t, location, "employee", "device-a")
		f.idp.Down(true)
		defer f.idp.Down(false)
		expect(t, f.api, get(callback, binding), 503)
		f.count(t, "SELECT count(*) FROM identity_sessions", 0)
	})
	t.Run("accounts-outage", func(t *testing.T) {
		f := setup(t)
		location, binding := begin(t, f.api)
		callback := f.idp.Authorize(t, location, "employee", "device-a")
		f.exec(t, "ALTER TABLE employees RENAME TO employees_offline")
		defer f.exec(t, "ALTER TABLE employees_offline RENAME TO employees")
		expect(t, f.api, get(callback, binding), 503)
		f.count(t, "SELECT count(*) FROM identity_sessions", 0)
	})
}

func testBrowser503ClosesUnreadRequestBodyOverTCP(t *testing.T) {
	f := setup(t)
	c := f.login(t, "device-a")
	token := csrf(t, f.api, c)
	srv := httptest.NewServer(f.api)
	defer srv.Close()
	client := &http.Client{Transport: &http.Transport{}}
	defer client.CloseIdleConnections()

	f.idp.Down(true)
	defer f.idp.Down(false)
	f.idp.Advance(2 * time.Minute)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+confirm, strings.NewReader(`{"value":5}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Origin", origin)
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Csrf-Token", token)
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

func testBrowserRouteReturnsWithout503OrUnavailableLogOnCanceledContext(t *testing.T) {
	f := setup(t)
	c := f.login(t, "device-a")
	logs := safelogtest.Capture(t)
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

func testCallbackRejectsNonBearerTokenType(t *testing.T) {
	pool := identitytest.Pool(t)
	identitytest.Apply(t, pool,
		"internal/platform/identity/browser/schema.sql",
		"internal/platform/identity/browser/attempts.sql",
		"examples/browser-confirm/migrations/00001_browser_confirm.sql")
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	jwk, err := jwkset.NewJWKFromKey(&priv.PublicKey, jwkset.JWKOptions{
		Metadata: jwkset.JWKMetadataOptions{KID: "k1", USE: "sig", ALG: "RS256"},
	})
	if err != nil {
		t.Fatal(err)
	}
	var (
		issuerURL string
		mu        sync.Mutex
		nonces    = make(map[string]string)
		tokenType = "MAC"
	)
	sign := func(typ string, claims jwt.MapClaims) string {
		tok := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
		tok.Header["typ"] = typ
		tok.Header["kid"] = "k1"
		raw, err := tok.SignedString(priv)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	oidcSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/realms/test/protocol/openid-connect/certs":
			_ = json.MarshalWrite(w, jwkset.JWKSMarshal{Keys: []jwkset.JWKMarshal{jwk.Marshal()}})
		case "/realms/test/protocol/openid-connect/token":
			if err := r.ParseForm(); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			mu.Lock()
			nonce := nonces[r.PostForm.Get("code")]
			tt := tokenType
			mu.Unlock()
			now := time.Now()
			_ = json.MarshalWrite(w, map[string]any{
				"access_token": sign("at+jwt", jwt.MapClaims{
					"iss": issuerURL, "aud": "invitations-api", "client_id": "invitations-web",
					"sub": "employee", "sid": "device-a", "scope": "openid invitations.write",
					"iat": now.Unix(), "exp": now.Add(5 * time.Minute).Unix(), "jti": rand.Text(),
				}),
				"id_token": sign("JWT", jwt.MapClaims{
					"iss": issuerURL, "aud": "invitations-web", "sub": "employee", "sid": "device-a",
					"nonce": nonce, "iat": now.Unix(), "exp": now.Add(5 * time.Minute).Unix(), "jti": rand.Text(),
				}),
				"refresh_token": rand.Text(),
				"token_type":    tt,
				"expires_in":    300,
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer oidcSrv.Close()
	issuerURL = oidcSrv.URL + "/realms/test"
	if _, err := pool.Exec(t.Context(), "INSERT INTO employees(account_id,issuer,subject) VALUES ($1,$2,'employee')", account, issuerURL); err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(oidcSrv.Certificate())
	trust, err := identity.NewTrust(identity.Config{
		Issuer: issuerURL, Roots: roots, MaxAge: time.Minute,
		RefreshInterval: time.Second, Timeout: time.Second, MaxBytes: 65536,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer trust.Close()
	cfg := browser.Config{
		Origin: origin, ClientID: "invitations-web", Audience: "invitations-api",
		Scope: "invitations.write", ClientSecret: identitytest.Secret,
		Keys: map[string][]byte{"v1": bytes.Repeat([]byte{2}, 32)}, ActiveKey: "v1",
		AttemptTTL: time.Minute, IdleTTL: 15 * time.Minute, AbsoluteTTL: time.Hour,
		RefreshTimeout: time.Second, RefreshBefore: 10 * time.Second,
	}
	server, err := browserconfirm.New(local.Config{
		Profile: "local", ListenOn: "127.0.0.1:8080",
		TimeoutMillis: 2000, MaxBytes: 65536, MaxConcurrent: 8,
	}, cfg, trust, pool)
	if err != nil {
		t.Fatal(err)
	}
	router, err := rest.NewServerless(server.Routes)
	if err != nil {
		t.Fatal(err)
	}
	api := http.HandlerFunc(router.Serve)

	callbackURL := func(location string) string {
		q := parse(t, location).Query()
		code := rand.Text()
		mu.Lock()
		nonces[code] = q.Get("nonce")
		mu.Unlock()
		return q.Get("redirect_uri") + "?" + url.Values{
			"code": {code}, "state": {q.Get("state")}, "iss": {issuerURL},
		}.Encode()
	}

	loc, binding := begin(t, api)
	expect(t, api, get(callbackURL(loc), binding), http.StatusBadRequest)
	var sessions int
	if err := pool.QueryRow(t.Context(), "SELECT count(*) FROM identity_sessions").Scan(&sessions); err != nil || sessions != 0 {
		t.Fatalf("non-Bearer token_type created %d sessions (%v), want 0", sessions, err)
	}

	mu.Lock()
	tokenType = "Bearer"
	mu.Unlock()
	loc, binding = begin(t, api)
	w := expect(t, api, get(callbackURL(loc), binding), http.StatusSeeOther)
	csrf(t, api, cookie(t, w, http.SameSiteStrictMode))
}
