//go:build integration

package authentication_test

import (
	"context"
	"crypto/rand"
	"encoding/json/v2"
	"io"
	"net"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"example.com/backend/internal/platform/runtime/safelog/safelogtest"
	"example.com/backend/tests/fixtures/oidc"
)

func rotatedPair(t *testing.T, p *identitytest.Provider) identitytest.Tokens {
	t.Helper()
	return identitytest.Tokens{Access: p.SignAccess(t, nil), ID: p.SignID(t, nil), Refresh: "rotated", Type: "Bearer"}
}

func testRefreshSingleSenderAndLogout(t *testing.T) {
	for _, action := range []string{"save", "logout", "backchannel"} {
		t.Run(action, func(t *testing.T) {
			f := newSessionTest(t)
			ctx := t.Context()
			a, b := f.replica(t), f.replica(t)
			cookie := f.login(t, a, "device-a")
			f.provider.Advance(6 * time.Minute)
			rotated := rotatedPair(t, f.provider)
			arrived := make(chan struct{}, 2)
			release := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			var badRefresh atomic.Bool
			f.provider.Refresh(func(w http.ResponseWriter, r *http.Request) {
				user, pass, ok := r.BasicAuth()
				if !ok || user != "portal" || pass != identitytest.Secret ||
					r.PostForm.Has("client_secret") || r.PostForm.Get("refresh_token") != f.provider.Latest().Refresh {
					badRefresh.Store(true)
				}
				arrived <- struct{}{}
				select {
				case <-release:
					_ = json.MarshalWrite(w, rotated)
				case <-r.Context().Done():
				}
			})
			var (
				wg      sync.WaitGroup
				gotCode int
			)
			wg.Go(func() {
				gotCode = send(a, get("/account", cookie).WithContext(ctx)).Code
			})
			defer func() {
				unblock()
				wg.Wait()
			}()
			select {
			case <-arrived:
			case <-time.After(5 * time.Second):
				t.Fatal("refresh did not reach provider")
			}
			if a.pool.Stat().AcquiredConns() != 0 {
				t.Error("refresh held a database connection across provider I/O")
			}
			f.check(t, b, cookie, true, 503)
			want := 200
			switch action {
			case "logout":
				f.revoke(t, b, cookie, "")
				want = 401
			case "backchannel":
				expect(t, b, notice(f.provider.SignLogout(t, nil)), 200)
				want = 401
			}
			unblock()
			wg.Wait()
			if badRefresh.Load() {
				t.Error("invalid refresh request or client authentication")
			}
			if gotCode != want {
				t.Fatalf("late result = %d, want %d", gotCode, want)
			}
			f.check(t, b, cookie, false, want)
			if f.provider.Refreshes() != 1 {
				t.Fatal("refresh token sent more than once")
			}
			if action == "save" {
				f.revoke(t, b, cookie, rotated.Refresh)
			}
		})
	}
}

func testRefreshConcurrentClaimRace(t *testing.T) {
	f := newSessionTest(t)
	ctx := t.Context()
	a, b := f.replica(t), f.replica(t)
	cookie := f.login(t, a, "device-a")
	f.provider.Advance(6 * time.Minute)
	rotated := rotatedPair(t, f.provider)
	arrived := make(chan struct{}, 2)
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	f.provider.Refresh(func(w http.ResponseWriter, r *http.Request) {
		arrived <- struct{}{}
		select {
		case <-release:
			_ = json.MarshalWrite(w, rotated)
		case <-r.Context().Done():
		}
	})
	lockTx, err := f.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	rollbackLock := sync.OnceFunc(func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		_ = lockTx.Rollback(cleanCtx)
	})
	defer rollbackLock()
	if _, err := lockTx.Exec(ctx, "LOCK TABLE identity_sessions IN SHARE MODE"); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	results := make(chan int, 2)
	for _, s := range []*sessionReplica{a, b} {
		wg.Go(func() {
			results <- send(s, get(session, cookie).WithContext(ctx)).Code
		})
	}
	defer func() {
		rollbackLock()
		unblock()
		wg.Wait()
	}()
	awaitLockWaiters(t, lockTx, "two replicas racing on refresh claim", 2, `SELECT count(*) FROM pg_locks
		WHERE relation = 'identity_sessions'::regclass AND mode = 'RowExclusiveLock' AND NOT granted`)
	if err := lockTx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-arrived:
	case <-time.After(3 * time.Second):
		t.Fatal("winning replica did not reach provider")
	}
	if first := <-results; first != 503 {
		t.Fatalf("losing replica status = %d, want 503", first)
	}
	unblock()
	wg.Wait()
	if second := <-results; second != 200 {
		t.Fatalf("winning replica status = %d, want 200", second)
	}
	if f.provider.Refreshes() != 1 {
		t.Fatalf("provider received %d refresh submissions, want 1", f.provider.Refreshes())
	}
	f.check(t, b, cookie, false, 200)
	f.revoke(t, b, cookie, rotated.Refresh)
}

func testRefreshBeforeSend(t *testing.T) {
	f := newSessionTest(t)
	b := f.replica(t)
	f.cfg.RefreshTimeout = 500 * time.Millisecond
	a := f.replica(t)
	cookie := f.login(t, a, "device-a")
	f.provider.Advance(6 * time.Minute)
	if err := a.trust.Ready(t.Context()); err != nil {
		t.Fatal(err)
	}
	assertCleared := func(t *testing.T) {
		t.Helper()
		var cleared bool
		if err := f.pool.QueryRow(t.Context(),
			"SELECT refreshing_until IS NULL FROM identity_sessions WHERE cookie_hash=$1", cookieHash(cookie)).Scan(&cleared); err != nil || !cleared {
			t.Fatalf("refresh claim remained set after pre-send failure (%v)", err)
		}
	}
	t.Run("handshake timeout", func(t *testing.T) {
		arrived := make(chan struct{})
		release := make(chan struct{})
		signalArrived := sync.OnceFunc(func() { close(arrived) })
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		f.provider.FailNextHandshake(func() {
			signalArrived()
			<-release
		})
		f.check(t, a, cookie, false, 503)
		select {
		case <-arrived:
		default:
			t.Fatal("refresh never reached stalled TLS handshake")
		}
		assertCleared(t)
	})
	f.provider.FailNextHandshake(nil)
	f.check(t, a, cookie, false, 503)
	assertCleared(t)
	rotated := rotatedPair(t, f.provider)
	var lostToken atomic.Bool
	f.provider.Refresh(func(w http.ResponseWriter, r *http.Request) {
		if r.PostForm.Get("refresh_token") != f.provider.Latest().Refresh {
			lostToken.Store(true)
		}
		_ = json.MarshalWrite(w, rotated)
	})
	f.check(t, b, cookie, true, 200)
	if lostToken.Load() {
		t.Error("pre-send failure lost the token")
	}
	if f.provider.Refreshes() != 1 {
		t.Fatal("expected one submission after recovery")
	}
}

func testRefreshSurvivesCallerCancellationAfterClaim(t *testing.T) {
	f := newSessionTest(t)
	a, b := f.replica(t), f.replica(t)
	cookie := f.login(t, a, "device-a")
	f.provider.Advance(6 * time.Minute)
	rotated := rotatedPair(t, f.provider)
	arrived := make(chan struct{})
	signalArrived := sync.OnceFunc(func() { close(arrived) })
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	var canceledByBrowser atomic.Bool
	f.provider.Refresh(func(w http.ResponseWriter, r *http.Request) {
		signalArrived()
		select {
		case <-release:
			_ = json.MarshalWrite(w, rotated)
		case <-r.Context().Done():
			canceledByBrowser.Store(true)
		}
	})
	reqCtx, cancel := context.WithCancel(t.Context())
	var (
		wg   sync.WaitGroup
		code int
	)
	wg.Go(func() {
		code = send(a, get(session, cookie).WithContext(reqCtx)).Code
	})
	defer func() {
		cancel()
		unblock()
		wg.Wait()
	}()
	select {
	case <-arrived:
	case <-time.After(3 * time.Second):
		t.Fatal("refresh did not reach provider")
	}
	cancel()
	unblock()
	wg.Wait()
	if canceledByBrowser.Load() {
		t.Error("provider refresh canceled when browser disconnected")
	}
	if code != 200 {
		t.Fatalf("refresh status after caller disconnect = %d", code)
	}
	f.check(t, b, cookie, false, 200)
	if f.provider.Refreshes() != 1 {
		t.Fatal("expected one refresh submission")
	}
	f.revoke(t, b, cookie, rotated.Refresh)
}

func testRefreshFallbackRechecksTrust(t *testing.T) {
	for _, failure := range []string{"before-send", "after-send"} {
		t.Run(failure, func(t *testing.T) {
			f := newSessionTest(t)
			s := f.replica(t)
			cookie := f.login(t, s, "device-a")
			p := f.provider
			p.Advance(4 * time.Minute)
			pair := rotatedPair(t, p)
			loseTrust := func() {
				p.Advance(10 * time.Second)
				p.Down(true)
			}
			if failure == "before-send" {
				if err := s.trust.Ready(t.Context()); err != nil {
					t.Fatal(err)
				}
				p.FailNextHandshake(loseTrust)
			} else {
				p.Refresh(func(w http.ResponseWriter, _ *http.Request) {
					loseTrust()
					_ = json.MarshalWrite(w, pair)
				})
			}
			f.check(t, s, cookie, true, 503)
			p.Down(false)
			p.Refresh(func(w http.ResponseWriter, _ *http.Request) { _ = json.MarshalWrite(w, pair) })
			b := f.replica(t)
			f.check(t, b, cookie, false, 200)
			if p.Refreshes() != 1 {
				t.Fatal("expected exactly one submitted refresh after trust recovered")
			}
			if failure == "after-send" {
				p.Advance(time.Minute)
				f.check(t, b, cookie, false, 401)
			}
		})
	}
}

func testRefreshAfterSigningKeyRetirement(t *testing.T) {
	f := newSessionTest(t)
	a := f.replica(t)
	cookie := f.login(t, a, "device-a")
	f.provider.RetireSigningKey(t)
	key := make([]byte, 32)
	rand.Read(key)
	f.cfg.ActiveKey, f.cfg.Keys["v2"] = "v2", key
	b := f.replica(t)
	f.check(t, b, cookie, false, 401)
	if f.provider.Refreshes() != 0 {
		t.Fatal("accepted a still-current token signed by a retired key")
	}
	f.provider.Advance(6 * time.Minute)
	f.provider.Down(true)
	f.check(t, f.replica(t), cookie, false, 503)
	f.provider.Down(false)
	pair := rotatedPair(t, f.provider)
	f.provider.Refresh(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.MarshalWrite(w, pair)
	})
	f.check(t, b, cookie, true, 200)
	delete(f.cfg.Keys, "v1")
	f.check(t, f.replica(t), cookie, false, 200)
	if f.provider.Refreshes() != 1 {
		t.Fatal("unexpected refresh count across signing and storage key changes")
	}
}

func testRefreshProviderFailures(t *testing.T) {
	for _, tc := range []struct {
		name      string
		elapsed   time.Duration
		immediate int
	}{
		{"invalid-grant", 4 * time.Minute, 401},
		{"lost-response", 6 * time.Minute, 401},
		{"unavailable", 6 * time.Minute, 503},
		{"still-valid", 4 * time.Minute, 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSessionTest(t)
			a := f.replica(t)
			cookie := f.login(t, a, "device-a")
			f.provider.Advance(tc.elapsed)
			f.provider.Refresh(func(w http.ResponseWriter, r *http.Request) {
				switch tc.name {
				case "invalid-grant":
					w.WriteHeader(http.StatusBadRequest)
					_, _ = w.Write([]byte(`{"error":"invalid_grant","error_description":"provider-secret"}`))
				case "lost-response":
					panic(http.ErrAbortHandler)
				default:
					w.WriteHeader(http.StatusServiceUnavailable)
				}
			})
			logs := safelogtest.Capture(t)
			f.check(t, a, cookie, true, tc.immediate)
			if tc.name == "unavailable" && !slices.Contains(authEvents(t, logs.String()), authEvent{Action: "refresh", Outcome: "unavailable"}) {
				t.Fatalf("missing refresh unavailable event on expired access token: %s", logs.String())
			}
			b := f.replica(t)
			if tc.name == "still-valid" {
				f.check(t, b, cookie, false, 200)
				f.provider.Advance(time.Minute)
			}
			f.check(t, b, cookie, false, 401)
			if f.provider.Refreshes() != 1 {
				t.Fatal("an already submitted refresh token was retried")
			}
		})
	}
}

func testRefreshRejectsChangedGrants(t *testing.T) {
	f := newSessionTest(t)
	s := f.replica(t)
	for _, name := range []string{
		"subject", "sid", "broader-scope", "missing-scope", "id-subject", "id-sid", "missing-refresh", "same-refresh", "token-type",
	} {
		t.Run(name, func(t *testing.T) {
			cookie := f.login(t, s, "device-a")
			p := f.provider
			p.Advance(6 * time.Minute)
			pair := rotatedPair(t, p)
			want := 401
			switch name {
			case "subject":
				pair.Access = p.SignAccess(t, map[string]any{"sub": "other"})
			case "sid":
				pair.Access = p.SignAccess(t, map[string]any{"sid": "device-b"})
			case "broader-scope":
				pair.Access = p.SignAccess(t, map[string]any{"scope": "openid write admin"})
			case "missing-scope":
				pair.Access = p.SignAccess(t, map[string]any{"scope": "openid"})
				want = 403
			case "id-subject":
				pair.ID = p.SignID(t, map[string]any{"sub": "other"})
			case "id-sid":
				pair.ID = p.SignID(t, map[string]any{"sid": "device-b"})
			case "missing-refresh":
				pair.Refresh = ""
			case "same-refresh":
				pair.Refresh = f.provider.Latest().Refresh
			case "token-type":
				pair.Type = "MAC"
			}
			before := p.Refreshes()
			p.Refresh(func(w http.ResponseWriter, _ *http.Request) { _ = json.MarshalWrite(w, pair) })
			f.check(t, s, cookie, true, want)
			f.check(t, s, cookie, false, 401)
			if p.Refreshes() != before+1 {
				t.Fatal("unexpected submission count")
			}
		})
	}
}

func testRefreshBeforeSendReturnsInvalidWhenSessionRevoked(t *testing.T) {
	f := newSessionTest(t)
	f.cfg.RefreshTimeout = 400 * time.Millisecond
	s := f.replica(t)
	cookie := f.login(t, s, "device-a")
	f.provider.Advance(4 * time.Minute)
	if err := s.trust.Ready(t.Context()); err != nil {
		t.Fatal(err)
	}
	var deleteErr atomic.Pointer[error]
	f.provider.FailNextHandshake(func() {
		if _, err := f.pool.Exec(t.Context(), "DELETE FROM identity_sessions WHERE cookie_hash=$1", cookieHash(cookie)); err != nil {
			deleteErr.Store(&err)
		}
	})
	f.check(t, s, cookie, false, 401)
	if err := deleteErr.Load(); err != nil {
		t.Fatal(*err)
	}
}

func testRefreshLeaseCoversInBudgetExchangeAndFinish(t *testing.T) {
	f := newSessionTest(t)
	f.cfg.RefreshTimeout = 300 * time.Millisecond
	s := f.replica(t)
	cookie := f.login(t, s, "device-a")
	f.provider.Advance(6 * time.Minute)
	rotated := rotatedPair(t, f.provider)
	var lease atomic.Int64
	var queryErr atomic.Pointer[error]
	f.provider.Refresh(func(w http.ResponseWriter, r *http.Request) {
		var d time.Duration
		if err := f.pool.QueryRow(r.Context(),
			"SELECT refreshing_until - clock_timestamp() FROM identity_sessions WHERE cookie_hash=$1", cookieHash(cookie)).Scan(&d); err != nil {
			queryErr.Store(&err)
		} else {
			lease.Store(int64(d))
		}
		timer := time.NewTimer(200 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-timer.C:
			_ = json.MarshalWrite(w, rotated)
		case <-r.Context().Done():
		}
	})
	f.check(t, s, cookie, false, 200)
	if err := queryErr.Load(); err != nil {
		t.Fatal(*err)
	}
	gotLease := time.Duration(lease.Load())
	if gotLease <= 2*f.cfg.RefreshTimeout {
		t.Fatalf("refresh lease %v did not leave headroom above 2*RefreshTimeout (%v)", gotLease, 2*f.cfg.RefreshTimeout)
	}
}

type dropReadConn struct {
	net.Conn
	arm     *atomic.Bool
	dropped *atomic.Bool
}

func (c *dropReadConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if err == nil && n > 0 && c.arm.CompareAndSwap(true, false) {
		c.dropped.Store(true)
		_ = c.Close()
		return 0, io.ErrUnexpectedEOF
	}
	return n, err
}

func testRefreshRecoversDroppedCommitResponse(t *testing.T) {
	f := newSessionTest(t)
	ctx := t.Context()
	var arm, dropped atomic.Bool
	poolCfg := f.pool.Config().Copy()
	baseDial := poolCfg.ConnConfig.DialFunc
	if baseDial == nil {
		baseDial = (&net.Dialer{Timeout: 5 * time.Second}).DialContext
	}
	poolCfg.ConnConfig.DialFunc = func(dialCtx context.Context, network, addr string) (net.Conn, error) {
		conn, err := baseDial(dialCtx, network, addr)
		if err != nil {
			return nil, err
		}
		return &dropReadConn{Conn: conn, arm: &arm, dropped: &dropped}, nil
	}
	a := f.withPool(t, poolCfg)
	b := f.replica(t)
	cookie := f.login(t, a, "device-a")
	f.provider.Advance(6 * time.Minute)
	rotated := rotatedPair(t, f.provider)
	f.provider.Refresh(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.MarshalWrite(w, rotated)
	})
	if _, err := f.pool.Exec(ctx, `CREATE FUNCTION pause_refresh_commit() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			PERFORM pg_advisory_xact_lock(hashtext(current_schema()), 77);
			RETURN NEW;
		END;
		$$;
		CREATE CONSTRAINT TRIGGER pause_refresh_commit AFTER UPDATE ON identity_sessions
			DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
			WHEN (NEW.version > OLD.version)
			EXECUTE FUNCTION pause_refresh_commit();`); err != nil {
		t.Fatal(err)
	}
	gate, err := f.pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer gate.Release()
	if _, err := gate.Exec(ctx, "SELECT pg_advisory_lock(hashtext(current_schema()), 77)"); err != nil {
		t.Fatal(err)
	}
	unlock := sync.OnceFunc(func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		_, _ = gate.Exec(cleanCtx, "SELECT pg_advisory_unlock(hashtext(current_schema()), 77)")
	})
	var (
		wg   sync.WaitGroup
		code int
	)
	wg.Go(func() {
		code = send(a, get("/account", cookie).WithContext(ctx)).Code
	})
	defer func() {
		unlock()
		wg.Wait()
	}()
	awaitLockWaiters(t, f.pool, "refresh commit trigger", 1, `SELECT count(*) FROM pg_locks
		WHERE locktype='advisory' AND NOT granted AND objsubid=2
		AND classid=(hashtext(current_schema())::bit(32)::bigint)::oid AND objid=77::oid`)
	arm.Store(true)
	unlock()
	wg.Wait()
	if code != http.StatusOK {
		t.Fatalf("dropped commit response during refresh returned %d, want 200", code)
	}
	if !dropped.Load() {
		t.Fatal("test did not drop the PostgreSQL reply after UPDATE committed")
	}
	var version int
	var cleared bool
	if err := f.pool.QueryRow(ctx,
		"SELECT version, refreshing_until IS NULL FROM identity_sessions WHERE cookie_hash=$1", cookieHash(cookie)).Scan(&version, &cleared); err != nil || version != 2 || !cleared {
		t.Fatalf("session state after dropped commit = (version=%d cleared=%v err=%v), want version=2 cleared=true", version, cleared, err)
	}
	if f.provider.Refreshes() != 1 {
		t.Fatalf("provider received %d refreshes, want 1", f.provider.Refreshes())
	}
	f.check(t, b, cookie, false, 200)
	f.revoke(t, b, cookie, rotated.Refresh)
}

func testRefreshPreSendFallbackWhileAccessTokenValid(t *testing.T) {
	f := newSessionTest(t)
	s := f.replica(t)
	b := f.replica(t)
	cookie := f.login(t, s, "device-a")
	f.provider.Advance(4 * time.Minute)
	if err := s.trust.Ready(t.Context()); err != nil {
		t.Fatal(err)
	}
	f.provider.FailNextHandshake(nil)
	logs := safelogtest.Capture(t)
	f.check(t, s, cookie, true, http.StatusOK)
	if f.provider.Refreshes() != 0 {
		t.Fatalf("pre-send failure recorded %d provider refreshes, want 0", f.provider.Refreshes())
	}
	if !slices.Contains(authEvents(t, logs.String()), authEvent{Action: "refresh", Outcome: "not_sent"}) {
		t.Fatalf("missing refresh not_sent event: %s", logs.String())
	}
	var version int
	var cleared bool
	if err := f.pool.QueryRow(t.Context(),
		"SELECT version, refreshing_until IS NULL FROM identity_sessions WHERE cookie_hash=$1", cookieHash(cookie)).Scan(&version, &cleared); err != nil || version != 1 || !cleared {
		t.Fatalf("session after pre-send fallback = (version=%d cleared=%v err=%v), want version=1 cleared=true", version, cleared, err)
	}
	rotated := rotatedPair(t, f.provider)
	var lostToken atomic.Bool
	f.provider.Refresh(func(w http.ResponseWriter, r *http.Request) {
		if r.PostForm.Get("refresh_token") != f.provider.Latest().Refresh {
			lostToken.Store(true)
		}
		_ = json.MarshalWrite(w, rotated)
	})
	f.check(t, b, cookie, true, http.StatusOK)
	if lostToken.Load() {
		t.Error("pre-send fallback lost the refresh token")
	}
	if f.provider.Refreshes() != 1 {
		t.Fatalf("follow-up refresh count = %d, want 1", f.provider.Refreshes())
	}
	if err := f.pool.QueryRow(t.Context(),
		"SELECT version FROM identity_sessions WHERE cookie_hash=$1", cookieHash(cookie)).Scan(&version); err != nil || version != 2 {
		t.Fatalf("version after follow-up refresh = %d (%v), want 2", version, err)
	}
	f.revoke(t, b, cookie, rotated.Refresh)
}
