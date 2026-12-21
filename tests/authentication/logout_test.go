package authentication_test

import (
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"example.com/backend/internal/platform/identity/identitytest"
)

func TestSSOReturnIsBoundAndSingleUseAfterImmediateLocalLogout(t *testing.T) {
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

func TestInvalidBackchannelLogoutCannotChangeASession(t *testing.T) {
	f := setup(t)
	c := f.login(t, "device-a")
	for name, claim := range map[string]map[string]any{
		"issuer": {"iss": "https://other.invalid/realms/test"}, "audience": {"aud": "other-client"},
		"subject": {"sub": "other"}, "nonce": {"nonce": "unexpected"}, "expired": {"exp": f.idp.Now().Unix() - 1},
		"missing-sid": {"sid": nil}, "missing-jti": {"jti": nil}, "missing-iat": {"iat": nil},
		"missing-exp": {"exp": nil}, "missing-event": {"events": nil},
	} {
		t.Run(name, func(t *testing.T) {
			expect(t, f.api, notice(f.idp.SignLogout(t, claim)), 400)
			csrf(t, f.api, c)
		})
	}
	invalidSigner := identitytest.New(t, f.cfg.ClientID, f.cfg.Audience, f.cfg.Scope)
	badSignature := invalidSigner.SignLogout(t, map[string]any{"iss": f.idp.Issuer})
	valid := f.idp.SignLogout(t, nil)
	wrongMedia := notice(valid)
	wrongMedia.Header.Set("Content-Type", "application/json")
	for _, r := range []*http.Request{
		notice(f.idp.Latest().ID), notice(badSignature), notice(valid, valid), wrongMedia,
		notice(strings.Repeat("x", 65537)),
	} {
		expect(t, f.api, r, 400)
		csrf(t, f.api, c)
	}
}

func TestBackchannelRevokesOnlyMatchingSessionsEvenOnRetry(t *testing.T) {
	f := setup(t)
	peer := f.replica(t)
	a, a2, b := f.login(t, "device-a"), f.login(t, "device-a"), f.login(t, "device-b")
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
	c := f.login(t, "device-c")
	expect(t, f.api, notice(token), 200)
	csrf(t, peer, b)
	csrf(t, peer, c)
}

func TestBackchannelWinsAgainstSuccessfulRefreshInFlight(t *testing.T) {
	f := setup(t)
	peer := f.replica(t)
	a := f.login(t, "device-a")
	old := f.idp.Latest().Refresh
	csrfToken := csrf(t, f.api, a)
	f.idp.Advance(4 * time.Minute)
	b := f.login(t, "device-b")
	f.idp.Advance(time.Minute)
	next := identitytest.Tokens{Access: f.idp.SignAccess(t, nil), Refresh: "replacement", Type: "Bearer", Expires: 300}
	started, release := make(chan string, 1), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	f.idp.Refresh(func(w http.ResponseWriter, r *http.Request) {
		started <- r.PostForm.Get("refresh_token")
		<-release
		if err := json.NewEncoder(w).Encode(next); err != nil {
			t.Error("failed to return successful refresh")
		}
	})
	done := make(chan int, 1)
	go func() {
		done <- send(f.api, post(confirm, a, csrfToken, `{"value":5}`)).Code
		close(done)
	}()
	defer func() {
		unblock()
		<-done
	}()
	select {
	case token := <-started:
		if token != old {
			t.Fatal("unexpected refresh grant")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("refresh request never reached provider")
	}
	expect(t, peer, notice(f.idp.SignLogout(t, nil)), 200)
	csrf(t, peer, b)
	unblock()
	if status := <-done; status != 401 {
		t.Fatalf("late refresh returned %d, want 401", status)
	}
	for _, api := range []http.Handler{f.api, peer} {
		expect(t, api, get(session, a), 401)
		csrf(t, api, b)
	}
	f.count(t, "SELECT count(*) FROM confirmations", 0)
}
