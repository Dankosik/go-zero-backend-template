//go:build integration

package authentication_test

import (
	"bufio"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json/v2"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	browserconfirm "example.com/backend/examples/browser-confirm"
	local "example.com/backend/internal/platform/runtime"
)

func (s authSuite) testSSOReturnAndGracefulDegradationWithoutEndSession(t *testing.T) {
	f := s.setup(t)
	c := f.login(t, "device-a")
	id := f.idp.Latest().ID
	w := expect(t, f.api, post(sso, c, ""), 303)
	u := parse(t, w.Header().Get("Location"))
	q := u.Query()
	u.RawQuery = ""
	if u.String() != f.idp.EndSessionURL() || len(q) != 3 ||
		q.Get("client_id") != f.cfg.ClientID || q.Get("post_logout_redirect_uri") != origin+"/auth/signed-out" || q.Get("state") == "" ||
		strings.Contains(w.Header().Get("Location")+w.Body.String(), id) {
		t.Fatal("unexpected end-session redirect")
	}
	binding := cookie(t, w, http.SameSiteLaxMode)
	peer := f.replica(t)
	expect(t, peer, get(session, c), 401)
	path := "/auth/signed-out?state=" + url.QueryEscape(q.Get("state"))
	expect(t, peer, get("/auth/signed-out?state=wrong", binding), 400)
	expect(t, peer, get(path), 400)
	expect(t, peer, get(path+"&error=denied", binding), 400)
	expect(t, peer, get("https://outside.invalid"+path, binding), 400)
	expect(t, peer, get("http://app.example.com"+path, binding), 400)
	loginLoc, loginBinding := begin(t, peer)
	loginState := parse(t, loginLoc).Query().Get("state")
	expect(t, peer, get("/auth/signed-out?state="+url.QueryEscape(loginState), loginBinding), 400)
	w = expect(t, peer, get(path, binding), 303)
	if w.Header().Get("Location") != "/" {
		t.Fatal("signed-out return did not clear the query")
	}
	clearedAuth := false
	for _, rc := range w.Result().Cookies() {
		if rc.Name == "__Host-authorization" && rc.Value == "" && rc.MaxAge < 0 {
			clearedAuth = true
		}
	}
	if !clearedAuth {
		t.Fatal("signed-out return did not clear __Host-authorization cookie")
	}
	expect(t, f.api, get(session, c), 401)
	f.count(t, "SELECT count(*) FROM identity_sessions", 0)

	// Provider without end_session_endpoint degrades cleanly to local logout + 303 /.
	noEnd := s.setup(t)
	noEnd.idp.DisableEndSession(true)
	c2 := noEnd.login(t, "device-no-end")
	w2 := expect(t, noEnd.api, post(sso, c2, ""), 303)
	if w2.Header().Get("Location") != "/" {
		t.Fatalf("SSO logout without end_session_endpoint redirected to %q, want /", w2.Header().Get("Location"))
	}
	expect(t, noEnd.api, get(session, c2), 401)
	noEnd.count(t, "SELECT count(*) FROM identity_sessions", 0)
}

func notice(tokens ...string) *http.Request {
	form := url.Values{"logout_token": tokens}
	r := post("/auth/backchannel-logout", nil, form.Encode())
	r.Header.Del("Origin")
	r.Header.Del("Sec-Fetch-Site")
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	return r
}

func (s authSuite) testInvalidBackchannelLogoutCannotChangeASession(t *testing.T) {
	f := s.setup(t)
	c := f.login(t, "device-a")
	valid := f.idp.SignLogout(t, nil)
	wrongMedia := notice(valid)
	wrongMedia.Header.Set("Content-Type", "application/json")
	oversized := f.idp.SignLogout(t, map[string]any{"padding": strings.Repeat("a", 66000)})
	chunkedOversized := notice(oversized)
	chunkedOversized.ContentLength = -1
	withQuery := notice(valid)
	withQuery.URL.RawQuery = "extra=1"
	compressed := notice(valid)
	compressed.Header.Set("Content-Encoding", "gzip")
	extraField := post("/auth/backchannel-logout", nil, url.Values{"logout_token": {valid}, "extra": {"1"}}.Encode())
	extraField.Header.Del("Origin")
	extraField.Header.Del("Sec-Fetch-Site")
	extraField.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	for _, r := range []*http.Request{
		notice(f.idp.SignLogout(t, map[string]any{"sub": "other"})),
		notice(f.idp.Latest().ID), notice(valid, valid), wrongMedia,
		notice(oversized), chunkedOversized, withQuery, compressed, extraField,
	} {
		expect(t, f.api, r, 400)
		checkSession(t, f.api, c)
	}
}

func (s authSuite) testBackchannelRevokesOnlyMatchingSessionsEvenOnRetry(t *testing.T) {
	f := s.setup(t)
	peer := f.replica(t)
	a, a2, b := f.login(t, "device-a"), f.login(t, "device-a"), f.login(t, "device-b")
	f.exec(t, `INSERT INTO identity_sessions (cookie_hash, account_id, issuer, client_id, subject, sid, idle_until, absolute_until)
		SELECT decode(md5('other-client-session'), 'hex'), account_id, issuer, 'other-client', 'other-subject', sid, idle_until, absolute_until
		FROM identity_sessions WHERE sid='device-a' LIMIT 1`)
	expect(t, f.api, notice(f.idp.SignLogout(t, map[string]any{"sid": "unrelated"})), 200)
	checkSession(t, peer, a)
	token := f.idp.SignLogout(t, map[string]any{"sub": nil})
	f.exec(t, "ALTER TABLE identity_sessions RENAME TO inaccessible")
	expect(t, peer, notice(token), 503)
	f.exec(t, "ALTER TABLE inaccessible RENAME TO identity_sessions")
	checkSession(t, peer, a)
	expect(t, peer, notice(token), 200)
	for _, api := range []http.Handler{f.api, peer} {
		expect(t, api, get(session, a), 401)
		expect(t, api, get(session, a2), 401)
		checkSession(t, api, b)
	}
	f.count(t, "SELECT count(*) FROM identity_sessions WHERE client_id='other-client' AND sid='device-a'", 1)
	c := f.login(t, "device-c")
	expect(t, f.api, notice(token), 200)
	checkSession(t, peer, b)
	checkSession(t, peer, c)
}

func (s authSuite) testBackchannelRevokesConcurrentSameSIDRelogin(t *testing.T) {
	f := s.setup(t)
	peer := f.replica(t)
	original := f.login(t, "device-a")
	f.exec(t, `CREATE FUNCTION pause_relogin() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			PERFORM pg_advisory_xact_lock(hashtext(current_schema()), 1);
			RETURN NEW;
		END;
		$$;
		CREATE TRIGGER pause_relogin BEFORE INSERT ON identity_sessions
			FOR EACH ROW EXECUTE FUNCTION pause_relogin();`)
	gate, err := f.pool.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer gate.Release()
	if _, err := gate.Exec(t.Context(), "SELECT pg_advisory_lock(hashtext(current_schema()), 1)"); err != nil {
		t.Fatal(err)
	}
	unlock := sync.OnceFunc(func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		_, _ = gate.Exec(cleanCtx, "SELECT pg_advisory_unlock(hashtext(current_schema()), 1)")
	})
	var (
		wg  sync.WaitGroup
		rel *httptest.ResponseRecorder
		rev *httptest.ResponseRecorder
	)
	defer func() {
		unlock()
		wg.Wait()
	}()
	location, binding := begin(t, f.api, original)
	callback := f.idp.Authorize(t, location, "employee", "device-a")
	wg.Go(func() {
		rel = send(f.api, get(callback, original, binding))
	})
	awaitLockWaiters(t, f.pool, "relogin trigger lock", 1, `SELECT count(*) FROM pg_locks
		WHERE locktype='advisory' AND NOT granted AND objsubid=2
		AND classid=(hashtext(current_schema())::bit(32)::bigint)::oid AND objid=1::oid`)
	logoutToken := f.idp.SignLogout(t, nil)
	wg.Go(func() {
		rev = send(peer, notice(logoutToken))
	})
	sidSum := sha256.Sum256([]byte(f.idp.Issuer + "\x00" + f.cfg.ClientID + "\x00device-a"))
	awaitLockWaiters(t, f.pool, "backchannel SID lock", 1, `SELECT count(*) FROM pg_locks
		WHERE locktype='advisory' AND NOT granted AND objsubid=1
		AND classid=$1::oid AND objid=$2::oid`,
		binary.BigEndian.Uint32(sidSum[:4]), binary.BigEndian.Uint32(sidSum[4:8]))
	unlock()
	wg.Wait()
	if rev.Code != 200 {
		t.Fatalf("back-channel logout returned %d, want 200", rev.Code)
	}
	f.count(t, "SELECT count(*) FROM identity_sessions", 0)
	for _, api := range []http.Handler{f.api, peer} {
		expect(t, api, get(session, original), 401)
		if rel.Code == 303 {
			expect(t, api, get(session, cookie(t, rel, http.SameSiteStrictMode)), 401)
		}
	}
}

func (s authSuite) testBackchannelBodyTimeoutReturns408(t *testing.T) {
	f := s.setup(t)
	logs := captureLogs(t)
	c := local.Config{
		Profile: "local", ListenOn: "127.0.0.1:8080",
		TimeoutMillis: 150, MaxBytes: 65536, MaxConcurrent: 8,
	}
	server, err := browserconfirm.New(c, f.cfg, f.trust(t), f.pool)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewTestServer(t, server)
	srv.Config.ReadTimeout = time.Duration(c.TimeoutMillis) * time.Millisecond
	srv.Start()

	conn, err := net.DialTimeout("tcp", srv.Listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := io.WriteString(conn, "POST /auth/backchannel-logout HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/x-www-form-urlencoded\r\nContent-Length: 100\r\n\r\nlogout_token=partial"); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusRequestTimeout {
		t.Fatalf("slow backchannel body returned %d, want 408 (%s)", resp.StatusCode, string(body))
	}
	var problem struct {
		Status int    `json:"status"`
		Code   string `json:"code"`
	}
	if json.Unmarshal(body, &problem) != nil || problem.Status != http.StatusRequestTimeout || problem.Code != "request_timeout" {
		t.Fatalf("unexpected 408 problem body %q", string(body))
	}
	if !slices.Contains(authEvents(t, logs.String()), authEvent{Action: "backchannel", Outcome: "timeout"}) {
		t.Fatalf("expected backchannel timeout event in logs: %s", logs.String())
	}
}

func (s authSuite) testLogoutRejectsAmbiguousCredentials(t *testing.T) {
	f := s.setup(t)
	c := f.login(t, "device-a")
	other := f.login(t, "device-b")
	for _, path := range []string{logout, sso} {
		t.Run(path, func(t *testing.T) {
			dup := post(path, c, "")
			dup.AddCookie(other)
			expect(t, f.api, dup, http.StatusUnauthorized)

			empty := post(path, &http.Cookie{Name: "__Host-session", Value: ""}, "")
			expect(t, f.api, empty, http.StatusUnauthorized)

			withAuth := post(path, c, "")
			withAuth.Header.Set("Authorization", "Bearer "+f.idp.Latest().Access)
			expect(t, f.api, withAuth, http.StatusUnauthorized)

			checkSession(t, f.api, c)
			checkSession(t, f.api, other)
		})
	}
	f.count(t, "SELECT count(*) FROM identity_sessions", 2)
}

func (s authSuite) testBackchannelLogoutReturns503WhenJWKSUnavailable(t *testing.T) {
	f := s.setup(t)
	c := f.login(t, "device-a")
	token := f.idp.SignLogout(t, nil)
	cold := f.replica(t)

	f.idp.Down(true)
	defer f.idp.Down(false)
	expect(t, cold, notice(token), http.StatusServiceUnavailable)
	f.idp.Advance(2 * time.Minute)
	expect(t, f.api, notice(token), http.StatusServiceUnavailable)
	f.count(t, "SELECT count(*) FROM identity_sessions", 1)

	f.idp.Down(false)
	expect(t, cold, notice(token), http.StatusOK)
	expect(t, f.api, get(session, c), http.StatusUnauthorized)
	f.count(t, "SELECT count(*) FROM identity_sessions", 0)
}
