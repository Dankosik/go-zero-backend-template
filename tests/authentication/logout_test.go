//go:build integration

package authentication_test

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json/v2"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/zeromicro/go-zero/rest"

	"example.com/backend/examples/browser-confirm"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/safelog/safelogtest"
	"example.com/backend/internal/platform/web"
)

func testSSOReturnIsBoundAndSingleUseAfterImmediateLocalLogout(t *testing.T) {
	f := setup(t)
	c := f.login(t, "device-a")
	id := f.idp.Latest().ID
	w := expect(t, f.api, post(sso, c, "", ""), 303)
	u := parse(t, w.Header().Get("Location"))
	q := u.Query()
	u.RawQuery = ""
	if u.String() != f.idp.Issuer+"/protocol/openid-connect/logout" || len(q) != 3 ||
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
	expect(t, f.api, get(path, binding), 400)
	expect(t, f.api, get(session, c), 401)
	f.count(t, "SELECT count(*) FROM identity_sessions", 0)
}

func notice(tokens ...string) *http.Request {
	form := url.Values{"logout_token": tokens}
	r := post("/auth/backchannel-logout", nil, "", form.Encode())
	r.Header.Del("Origin")
	r.Header.Del("Sec-Fetch-Site")
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	return r
}

func testInvalidBackchannelLogoutCannotChangeASession(t *testing.T) {
	f := setup(t)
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
	extraField := post("/auth/backchannel-logout", nil, "", url.Values{"logout_token": {valid}, "extra": {"1"}}.Encode())
	extraField.Header.Del("Origin")
	extraField.Header.Del("Sec-Fetch-Site")
	extraField.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	for _, r := range []*http.Request{
		notice(f.idp.SignLogout(t, map[string]any{"sub": "other"})),
		notice(f.idp.Latest().ID), notice(valid, valid), wrongMedia,
		notice(oversized), chunkedOversized, withQuery, compressed, extraField,
	} {
		expect(t, f.api, r, 400)
		csrf(t, f.api, c)
	}
}

func testBackchannelRevokesOnlyMatchingSessionsEvenOnRetry(t *testing.T) {
	f := setup(t)
	peer := f.replica(t)
	a, a2, b := f.login(t, "device-a"), f.login(t, "device-a"), f.login(t, "device-b")
	f.exec(t, `INSERT INTO identity_sessions (cookie_hash, account_id, issuer, client_id, subject, sid, key_id, sealed, idle_until, absolute_until)
		SELECT decode(md5('other-client-session'), 'hex'), account_id, issuer, 'other-client', 'other-subject', sid, key_id, sealed, idle_until, absolute_until
		FROM identity_sessions WHERE sid='device-a' LIMIT 1`)
	expect(t, f.api, notice(f.idp.SignLogout(t, map[string]any{"sid": "unrelated"})), 200)
	csrf(t, peer, a)
	token := f.idp.SignLogout(t, map[string]any{"sub": nil})
	f.exec(t, "ALTER TABLE identity_sessions RENAME TO inaccessible")
	expect(t, peer, notice(token), 503)
	f.exec(t, "ALTER TABLE inaccessible RENAME TO identity_sessions")
	csrf(t, peer, a)
	expect(t, peer, notice(token), 200)
	for _, api := range []http.Handler{f.api, peer} {
		expect(t, api, get(session, a), 401)
		expect(t, api, get(session, a2), 401)
		csrf(t, api, b)
	}
	f.count(t, "SELECT count(*) FROM identity_sessions WHERE client_id='other-client' AND sid='device-a'", 1)
	c := f.login(t, "device-c")
	expect(t, f.api, notice(token), 200)
	csrf(t, peer, b)
	csrf(t, peer, c)
}

func testBackchannelRevokesConcurrentSameSIDRelogin(t *testing.T) {
	f := setup(t)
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
		_, _ = gate.Exec(t.Context(), "SELECT pg_advisory_unlock(hashtext(current_schema()), 1)")
	})
	defer unlock()
	location, binding := begin(t, f.api, original)
	callback := f.idp.Authorize(t, location, "employee", "device-a")
	relogin := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		relogin <- send(f.api, get(callback, original, binding))
		close(relogin)
	}()
	defer func() {
		unlock()
		<-relogin
	}()
	waitLock := func(query string, args ...any) {
		t.Helper()
		waitCtx, waitCancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer waitCancel()
		pending := errors.New("advisory lock waiter not yet observed")
		_, err := backoff.Retry(waitCtx, func() (struct{}, error) {
			var blocked int
			if err := f.pool.QueryRow(waitCtx, query, args...).Scan(&blocked); err != nil {
				return struct{}{}, backoff.Permanent(err)
			}
			if blocked >= 1 {
				return struct{}{}, nil
			}
			return struct{}{}, pending
		}, backoff.WithBackOff(backoff.NewConstantBackOff(10*time.Millisecond)), backoff.WithMaxElapsedTime(0))
		if err != nil {
			t.Fatalf("timed out waiting for advisory lock waiter: %v", err)
		}
	}
	waitLock(`SELECT count(*) FROM pg_locks
		WHERE locktype='advisory' AND NOT granted AND objsubid=2
		AND classid=(hashtext(current_schema())::bit(32)::bigint)::oid AND objid=1::oid`)
	revoked := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		revoked <- send(peer, notice(f.idp.SignLogout(t, nil)))
		close(revoked)
	}()
	defer func() {
		unlock()
		<-revoked
	}()
	sidSum := sha256.Sum256([]byte(f.idp.Issuer + "\x00" + f.cfg.ClientID + "\x00device-a"))
	waitLock(`SELECT count(*) FROM pg_locks
		WHERE locktype='advisory' AND NOT granted AND objsubid=1
		AND classid=$1::oid AND objid=$2::oid`,
		binary.BigEndian.Uint32(sidSum[:4]), binary.BigEndian.Uint32(sidSum[4:8]))
	unlock()
	rel, rev := <-relogin, <-revoked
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

func testLocalLogoutInvalidatesInFlightBrowserCallback(t *testing.T) {
	for _, tc := range []struct {
		name           string
		path           string
		withSession    bool
		staleSession   bool
		sendBinding    bool
		failBeginLog   bool
		wantLogoutCode int
	}{
		{"logout-without-session", logout, false, false, true, false, 204},
		{"logout-with-session", logout, true, false, true, false, 204},
		{"logout-stale-session", logout, false, true, true, false, 204},
		{"logout-without-binding", logout, true, false, false, false, 204},
		{"sso-without-session", sso, false, false, true, false, 303},
		{"sso-with-session", sso, true, false, true, false, 303},
		{"sso-without-binding", sso, true, false, false, false, 303},
		{"sso-begin-fails", sso, true, false, true, true, 503},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := setup(t)
			var existing *http.Cookie
			if tc.withSession {
				existing = f.login(t, "existing")
			}
			started := make(chan struct{})
			resume := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(resume) })
			paused, err := browser.New(f.cfg, f.trust(t), f.pool, func(ctx context.Context, _ browser.AccountQuery) (uuid.UUID, error) {
				close(started)
				select {
				case <-ctx.Done():
					return uuid.Nil(), ctx.Err()
				case <-resume:
					return uuid.MustParse(account), nil
				}
			})
			if err != nil {
				t.Fatal(err)
			}
			s, err := web.New("paused", local.Config{Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 2000, MaxConcurrent: 4, MaxBytes: 4096}, nil)
			if err != nil {
				t.Fatal(err)
			}
			paused.Register(s.Routes)
			router, err := rest.NewServerless(s.Routes)
			if err != nil {
				t.Fatal(err)
			}
			var loginCookies []*http.Cookie
			if existing != nil {
				loginCookies = []*http.Cookie{existing}
			}
			location, binding := begin(t, f.api, loginCookies...)
			callback := f.idp.Authorize(t, location, "employee", "in-flight")
			response := make(chan *httptest.ResponseRecorder, 1)
			go func() {
				response <- send(http.HandlerFunc(router.Serve), get(callback, append(loginCookies, binding)...))
				close(response)
			}()
			defer func() {
				unblock()
				<-response
			}()
			select {
			case <-started:
			case <-time.After(3 * time.Second):
				t.Fatal("callback did not reach account lookup")
			}
			if tc.failBeginLog {
				f.exec(t, `CREATE FUNCTION fail_sso_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
					BEGIN
						IF NEW.signing_out THEN
							RAISE EXCEPTION 'simulated logout attempt insert failure';
						END IF;
						RETURN NEW;
					END;
					$$;
					CREATE TRIGGER fail_sso_attempt BEFORE INSERT ON identity_attempts
						FOR EACH ROW EXECUTE FUNCTION fail_sso_attempt();`)
			}
			logoutCookie := existing
			if tc.staleSession {
				logoutCookie = &http.Cookie{Name: "__Host-session", Value: "stale-nonexistent-session"}
			}
			logoutReq := post(tc.path, logoutCookie, "", "")
			if tc.sendBinding {
				logoutReq.AddCookie(binding)
			}
			logoutResp := expect(t, f.api, logoutReq, tc.wantLogoutCode)
			if tc.failBeginLog {
				clearedSession, clearedBinding := false, false
				for _, c := range logoutResp.Result().Cookies() {
					if c.Name == "__Host-session" && c.Value == "" && c.MaxAge < 0 {
						clearedSession = true
					}
					if c.Name == binding.Name && c.Value == "" && c.MaxAge < 0 {
						clearedBinding = true
					}
				}
				if !clearedSession || !clearedBinding {
					t.Fatalf("failed SSO logout did not clear cookies: session=%v binding=%v", clearedSession, clearedBinding)
				}
			}
			unblock()
			if w := <-response; w.Code != http.StatusBadRequest || w.Header().Get("Set-Cookie") != "" {
				t.Fatalf("in-flight callback after %s returned %d with Set-Cookie=%q, want 400 without cookie", tc.path, w.Code, w.Header().Get("Set-Cookie"))
			}
			f.count(t, "SELECT count(*) FROM identity_sessions", 0)
		})
	}
}

func testConcurrentLogoutAndCallbackSerializeWithoutDeadlock(t *testing.T) {
	for _, tc := range []struct {
		name     string
		path     string
		wantCode int
	}{
		{"logout", logout, 204},
		{"logout-sso", sso, 303},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := setup(t)
			peer := f.replica(t)
			original := f.login(t, "device-a")
			f.exec(t, `CREATE FUNCTION pause_create() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN
					PERFORM pg_advisory_xact_lock(hashtext(current_schema()), 2);
					RETURN NEW;
				END;
				$$;
				CREATE TRIGGER pause_create BEFORE INSERT ON identity_sessions
					FOR EACH ROW EXECUTE FUNCTION pause_create();`)
			gate, err := f.pool.Acquire(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			defer gate.Release()
			if _, err := gate.Exec(t.Context(), "SELECT pg_advisory_lock(hashtext(current_schema()), 2)"); err != nil {
				t.Fatal(err)
			}
			unlock := sync.OnceFunc(func() {
				_, _ = gate.Exec(t.Context(), "SELECT pg_advisory_unlock(hashtext(current_schema()), 2)")
			})
			defer unlock()
			location, binding := begin(t, f.api, original)
			callback := f.idp.Authorize(t, location, "employee", "device-b")
			cbDone := make(chan *httptest.ResponseRecorder, 1)
			go func() {
				cbDone <- send(f.api, get(callback, original, binding))
				close(cbDone)
			}()
			defer func() {
				unlock()
				<-cbDone
			}()
			waitLock := func(label, query string, args ...any) {
				t.Helper()
				waitCtx, waitCancel := context.WithTimeout(t.Context(), 3*time.Second)
				defer waitCancel()
				pending := errors.New("lock waiter not yet observed")
				_, err := backoff.Retry(waitCtx, func() (struct{}, error) {
					var waiters int
					if err := f.pool.QueryRow(waitCtx, query, args...).Scan(&waiters); err != nil {
						return struct{}{}, backoff.Permanent(err)
					}
					if waiters >= 1 {
						return struct{}{}, nil
					}
					return struct{}{}, pending
				}, backoff.WithBackOff(backoff.NewConstantBackOff(10*time.Millisecond)), backoff.WithMaxElapsedTime(0))
				if err != nil {
					t.Fatalf("timed out waiting for %s: %v", label, err)
				}
			}
			waitLock("callback trigger pause", `SELECT count(*) FROM pg_locks
				WHERE locktype='advisory' AND NOT granted AND objsubid=2
				AND classid=(hashtext(current_schema())::bit(32)::bigint)::oid AND objid=2::oid`)
			logoutDone := make(chan *httptest.ResponseRecorder, 1)
			go func() {
				req := post(tc.path, original, "", "")
				req.AddCookie(binding)
				logoutDone <- send(peer, req)
				close(logoutDone)
			}()
			defer func() {
				unlock()
				<-logoutDone
			}()
			prevHash := sha256.Sum256([]byte(original.Value))
			prevDigest := sha256.New()
			prevDigest.Write([]byte("prev\x00" + f.idp.Issuer + "\x00" + f.cfg.ClientID + "\x00"))
			prevDigest.Write(prevHash[:])
			prevSum := prevDigest.Sum(nil)
			waitLock("concurrent logout to wait on prevLock", `SELECT count(*) FROM pg_locks
				WHERE locktype='advisory' AND NOT granted AND objsubid=2
				AND classid=$1::oid AND objid=$2::oid`,
				binary.BigEndian.Uint32(prevSum[:4]), binary.BigEndian.Uint32(prevSum[4:8]))
			unlock()
			cbResp, logResp := <-cbDone, <-logoutDone
			if cbResp.Code == http.StatusServiceUnavailable || logResp.Code == http.StatusServiceUnavailable {
				t.Fatalf("deadlock/503 between callback (%d) and %s (%d)", cbResp.Code, tc.path, logResp.Code)
			}
			if cbResp.Code != http.StatusSeeOther || logResp.Code != tc.wantCode {
				t.Fatalf("callback=%d logout=%d, want 303 and %d", cbResp.Code, logResp.Code, tc.wantCode)
			}
			f.count(t, "SELECT count(*) FROM identity_sessions", 1)
			expect(t, f.api, get(session, original), 401)
			csrf(t, peer, cookie(t, cbResp, http.SameSiteStrictMode))
		})
	}
}

func testLocalLogoutRevocationTelemetryDistinguishesTimeoutFromCancel(t *testing.T) {
	t.Run("deadline-exceeded", func(t *testing.T) {
		f := setup(t)
		c := f.login(t, "device-a")
		release := make(chan struct{})
		defer close(release)
		f.idp.Revoke(func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-r.Context().Done():
			case <-release:
			}
		})
		logs := safelogtest.Capture(t)
		ctx, cancel := context.WithTimeout(t.Context(), 120*time.Millisecond)
		defer cancel()
		expect(t, f.api, post(logout, c, "", "").WithContext(ctx), 204)
		var sawUnavailable bool
		for line := range strings.Lines(logs.String()) {
			var entry struct {
				Content string `json:"content"`
				Action  string `json:"action"`
				Outcome string `json:"outcome"`
			}
			if json.Unmarshal([]byte(line), &entry) == nil &&
				entry.Content == "browser authentication" &&
				entry.Action == "revocation" && entry.Outcome == "unavailable" {
				sawUnavailable = true
			}
		}
		if !sawUnavailable {
			t.Fatalf("deadline timeout during revocation did not record revocation unavailable: %s", logs.String())
		}
	})
	t.Run("canceled", func(t *testing.T) {
		f := setup(t)
		c := f.login(t, "device-a")
		started := make(chan struct{})
		release := make(chan struct{})
		defer close(release)
		f.idp.Revoke(func(w http.ResponseWriter, r *http.Request) {
			close(started)
			select {
			case <-r.Context().Done():
			case <-release:
			}
		})
		logs := safelogtest.Capture(t)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan *httptest.ResponseRecorder, 1)
		go func() {
			done <- send(f.api, post(logout, c, "", "").WithContext(ctx))
		}()
		select {
		case <-started:
		case <-time.After(3 * time.Second):
			t.Fatal("revocation request never reached provider")
		}
		cancel()
		<-done
		for line := range strings.Lines(logs.String()) {
			var entry struct {
				Content string `json:"content"`
				Action  string `json:"action"`
				Outcome string `json:"outcome"`
			}
			if json.Unmarshal([]byte(line), &entry) == nil &&
				entry.Content == "browser authentication" && entry.Action == "revocation" {
				t.Fatalf("canceled revocation unexpectedly recorded outcome %q: %s", entry.Outcome, logs.String())
			}
		}
	})
}

func testBackchannelBodyTimeoutReturns408(t *testing.T) {
	f := setup(t)
	logs := safelogtest.Capture(t)
	c := local.Config{
		Profile: "local", ListenOn: "127.0.0.1:8080",
		TimeoutMillis: 150, MaxBytes: 65536, MaxConcurrent: 8,
	}
	server, err := browserconfirm.New(c, f.cfg, f.trust(t), f.pool)
	if err != nil {
		t.Fatal(err)
	}
	router, err := rest.NewServerless(server.Routes)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(router.Serve))
	srv.Config.ReadTimeout = time.Duration(c.TimeoutMillis) * time.Millisecond
	srv.Start()
	defer srv.Close()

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
	if !strings.Contains(logs.String(), `"outcome":"timeout"`) {
		t.Fatalf("expected timeout outcome in logs: %s", logs.String())
	}
}

func testRevokeAuthEscapesSpecialClientSecret(t *testing.T) {
	f := setup(t)
	c := f.login(t, "device-a")
	wantRefresh := f.idp.Latest().Refresh
	const specialSecret = "sec+ret/with=chars&more"
	f.cfg.ClientSecret = specialSecret
	replica := f.replica(t)
	var sawRevoke bool
	f.idp.Revoke(func(w http.ResponseWriter, r *http.Request) {
		sawRevoke = true
		rawUser, rawPass, ok := r.BasicAuth()
		if !ok {
			t.Error("missing Basic auth header on refresh revocation")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		wantEscapedPass := url.QueryEscape(specialSecret)
		if rawUser != url.QueryEscape(f.cfg.ClientID) || rawPass != wantEscapedPass {
			t.Errorf("Basic auth got (%q, %q), want escaped (%q, %q)", rawUser, rawPass, url.QueryEscape(f.cfg.ClientID), wantEscapedPass)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		decodedPass, err := url.QueryUnescape(rawPass)
		if err != nil || decodedPass != specialSecret {
			t.Errorf("unescaped client secret = (%q, %v), want %q", decodedPass, err, specialSecret)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.PostFormValue("token") != wantRefresh || r.PostFormValue("token_type_hint") != "refresh_token" {
			t.Errorf("unexpected revoke form: token=%q hint=%q", r.PostFormValue("token"), r.PostFormValue("token_type_hint"))
		}
		w.WriteHeader(http.StatusOK)
	})
	logs := safelogtest.Capture(t)
	expect(t, replica, post(logout, c, "", ""), http.StatusNoContent)
	if !sawRevoke {
		t.Fatal("logout did not call provider revocation endpoint")
	}
	if !strings.Contains(logs.String(), `"action":"revocation"`) || !strings.Contains(logs.String(), `"outcome":"accepted"`) {
		t.Fatalf("missing accepted revocation log: %s", logs.String())
	}
	f.count(t, "SELECT count(*) FROM identity_sessions", 0)
}

func testLogoutRejectsAmbiguousCredentials(t *testing.T) {
	f := setup(t)
	c := f.login(t, "device-a")
	other := f.login(t, "device-b")
	for _, path := range []string{logout, sso} {
		t.Run(path, func(t *testing.T) {
			dup := post(path, c, "", "")
			dup.AddCookie(other)
			expect(t, f.api, dup, http.StatusUnauthorized)

			empty := post(path, &http.Cookie{Name: "__Host-session", Value: ""}, "", "")
			expect(t, f.api, empty, http.StatusUnauthorized)

			withAuth := post(path, c, "", "")
			withAuth.Header.Set("Authorization", "Bearer "+f.idp.Latest().Access)
			expect(t, f.api, withAuth, http.StatusUnauthorized)

			csrf(t, f.api, c)
			csrf(t, f.api, other)
		})
	}
	f.count(t, "SELECT count(*) FROM identity_sessions", 2)
}

func testBackchannelLogoutReturns503WhenJWKSUnavailable(t *testing.T) {
	f := setup(t)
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
