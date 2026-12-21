package authentication_test

import (
	"bytes"
	"context"
	"net/http"
	"testing"
	"time"

	"example.com/backend/internal/platform/identity/browser"

	"github.com/google/uuid"
)

func TestStoredSessionsProtectCredentialsAcrossKeyRotation(t *testing.T) {
	f := setup(t)
	c := f.login(t, "device-a")
	first := f.idp.Latest()
	f.assertSealed(t, c.Value, first.ID, first.Access, first.Refresh)
	f.cfg.Keys["v2"] = bytes.Repeat([]byte{2}, 32)
	f.cfg.ActiveKey = "v2"
	rotated := f.replica(t)
	csrf(t, rotated, c)
	delete(f.cfg.Keys, "v1")
	current := f.replica(t)
	expect(t, current, get(session, c), 503)
	f.idp.Advance(5 * time.Minute)
	csrf(t, rotated, c)
	if f.idp.Refreshes() != 1 {
		t.Fatal("expected a token rotation using the previous session key")
	}
	csrf(t, current, c)
	f.count(t, "SELECT count(*) FROM identity_sessions WHERE key_id='v2'", 1)
	next := f.idp.Latest()
	if next.Refresh == first.Refresh {
		t.Fatal("provider did not rotate the refresh token")
	}
	f.assertSealed(t, c.Value, next.Access, next.Refresh)
}

func (f *fixture) assertSealed(t *testing.T, secrets ...string) {
	t.Helper()
	for _, secret := range secrets {
		var leaked bool
		err := f.pool.QueryRow(t.Context(), `SELECT EXISTS (SELECT FROM identity_sessions s
			WHERE position($1::text IN row_to_json(s)::text)>0
			   OR position(convert_to($1,'UTF8') IN cookie_hash)>0
			   OR position(convert_to($1,'UTF8') IN sealed)>0)`, secret).Scan(&leaked)
		if err != nil || secret == "" || leaked {
			t.Fatalf("stored credential check failed (%T)", err)
		}
	}
}

func TestIdleAndAbsoluteExpiryAndSelectiveCleanup(t *testing.T) {
	f := setup(t)
	c := f.login(t, "idle")
	f.exec(t, `UPDATE identity_sessions SET idle_until=statement_timestamp()+interval '10 seconds',
		absolute_until=statement_timestamp()+interval '60 seconds'`)
	for range 2 {
		csrf(t, f.api, c)
	}
	f.count(t, "SELECT count(*) FROM identity_sessions WHERE absolute_until-idle_until=interval '50 seconds'", 1)
	f.exec(t, "UPDATE identity_sessions SET idle_until=clock_timestamp()-interval '1 second'")
	expect(t, f.api, get(session, c), 401)
	active := f.login(t, "active")
	f.exec(t, `UPDATE identity_sessions SET idle_until=statement_timestamp()+interval '10 seconds',
		absolute_until=statement_timestamp()+interval '60 seconds' WHERE sid='active'`)
	token := csrf(t, f.api, active)
	expect(t, f.api, post(confirm, active, token, `{"value":5}`), 200)
	f.count(t, "SELECT count(*) FROM identity_sessions WHERE sid='active' AND idle_until=absolute_until AND absolute_until<clock_timestamp()+interval '61 seconds'", 1)
	f.exec(t, "UPDATE identity_sessions SET absolute_until=clock_timestamp()-interval '1 second' WHERE sid='active'")
	expect(t, f.api, get(session, active), 401)
	live := f.login(t, "live")
	begin(t, f.api)
	f.exec(t, "UPDATE identity_attempts SET expires_at=clock_timestamp()-interval '1 second'")
	location, binding := begin(t, f.api)
	callback := f.idp.Authorize(t, location, "employee", "after-cleanup")
	maintenance, err := browser.New(f.cfg, f.trust(t), f.pool, func(context.Context, string, string, bool) (uuid.UUID, error) {
		return uuid.Nil, browser.ErrForbidden
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := maintenance.PruneSessions(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := maintenance.PruneAttempts(t.Context()); err != nil {
		t.Fatal(err)
	}
	f.count(t, "SELECT count(*) FROM identity_sessions", 1)
	f.count(t, "SELECT count(*) FROM identity_attempts", 1)
	csrf(t, f.api, live)
	expect(t, f.api, get(callback, binding), 303)
}

func TestLocalLogoutSurvivesUnavailableProviderAndStoreRecovery(t *testing.T) {
	f := setup(t)
	peer := f.replica(t)
	c := f.login(t, "device-a")
	csrf(t, peer, c)
	f.exec(t, "ALTER TABLE identity_sessions RENAME TO inaccessible")
	expect(t, f.api, post(logout, c, "", ""), 503)
	f.exec(t, "ALTER TABLE inaccessible RENAME TO identity_sessions")
	csrf(t, peer, c)
	f.idp.Down(true)
	f.idp.Advance(2 * time.Minute)
	expect(t, f.api, get(session, c), 503)
	expect(t, f.api, get("/readyz"), 200)
	w := expect(t, peer, post(logout, c, "", ""), 204)
	cleared := false
	for _, v := range w.Result().Cookies() {
		if v.Name == c.Name && v.Value == "" && v.MaxAge < 0 && v.SameSite == http.SameSiteStrictMode {
			cleared = true
		}
	}
	if !cleared || f.idp.Revocations() != 1 {
		t.Fatal("expected a deleted session cookie and one external revocation attempt")
	}
	for _, api := range []http.Handler{f.api, peer} {
		expect(t, api, get(session, c), 401)
		expect(t, api, post(logout, c, "", ""), 204)
	}
	f.idp.Down(false)
	f.idp.Advance(time.Second)
	expect(t, peer, get(session, c), 401)
	expect(t, peer, post(logout, nil, "", ""), 204)
	csrf(t, peer, f.login(t, "device-b"))
}

func TestRestoreDiscardsSessionsAndAttemptsButPreservesProductData(t *testing.T) {
	f := setup(t)
	c := f.login(t, "device-a")
	token := csrf(t, f.api, c)
	expect(t, f.api, post(confirm, c, token, `{"value":5}`), 200)
	location, binding := begin(t, f.api)
	callback := f.idp.Authorize(t, location, "employee", "device-b")
	f.exec(t, "CREATE TABLE snapshot_sessions AS TABLE identity_sessions; CREATE TABLE snapshot_attempts AS TABLE identity_attempts")
	expect(t, f.api, post(logout, c, "", ""), 204)
	expect(t, f.api, get(session, c), 401)
	f.exec(t, `TRUNCATE identity_sessions, identity_attempts;
		INSERT INTO identity_sessions TABLE snapshot_sessions;
		INSERT INTO identity_attempts TABLE snapshot_attempts`)
	f.count(t, "SELECT count(*) FROM identity_sessions", 1)
	f.count(t, "SELECT count(*) FROM identity_attempts", 1)
	f.exec(t, "TRUNCATE identity_attempts, identity_sessions")
	f.api = f.replica(t)
	expect(t, f.api, get(session, c), 401)
	expect(t, f.api, get(callback, binding), 400)
	csrf(t, f.api, f.login(t, "new-device"))
	f.count(t, "SELECT count(*) FROM confirmations WHERE account_id='"+account+"' AND value=5", 1)
}

func TestLoginSucceedsAfterPriorSessionPrunedOrRevoked(t *testing.T) {
	for _, cause := range []string{"expired-pruned", "logged-out", "other-client"} {
		t.Run(cause, func(t *testing.T) {
			f := setup(t)
			old := f.login(t, "device-a")
			switch cause {
			case "expired-pruned":
				f.exec(t, "UPDATE identity_sessions SET idle_until=clock_timestamp()-interval '1 second'")
				expect(t, f.api, get(session, old), 401)
			case "other-client":
				f.exec(t, "UPDATE identity_sessions SET client_id='other-client'")
				expect(t, f.api, get(session, old), 401)
			}
			location, binding := begin(t, f.api, old)
			callback := f.idp.Authorize(t, location, "employee", "device-b")
			switch cause {
			case "expired-pruned":
				maintenance, err := browser.New(f.cfg, f.trust(t), f.pool, func(context.Context, string, string, bool) (uuid.UUID, error) {
					return uuid.Nil, browser.ErrForbidden
				})
				if err != nil {
					t.Fatal(err)
				}
				if err := maintenance.PruneSessions(t.Context()); err != nil {
					t.Fatal(err)
				}
			case "logged-out":
				expect(t, f.api, post(logout, old, "", ""), 204)
			}
			w := expect(t, f.api, get(callback, old, binding), 303)
			fresh := cookie(t, w, http.SameSiteStrictMode)
			if fresh.Value == old.Value {
				t.Fatal("reused previous session cookie")
			}
			csrf(t, f.replica(t), fresh)
		})
	}
}
