//go:build integration

package authentication_test

import (
	"context"
	"crypto/rand"
	"encoding/json/v2"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/zeromicro/go-zero/core/logx/logtest"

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
			f.provider.Refresh(func(w http.ResponseWriter, r *http.Request) {
				user, pass, ok := r.BasicAuth()
				if !ok || user != "portal" || pass != identitytest.Secret ||
					r.PostForm.Has("client_secret") || r.PostForm.Get("refresh_token") != f.provider.Latest().Refresh {
					t.Error("invalid refresh request or client authentication")
				}
				arrived <- struct{}{}
				select {
				case <-release:
					_ = json.MarshalWrite(w, rotated)
				case <-r.Context().Done():
				}
			})
			result := make(chan int, 1)
			go func() {
				result <- send(a, get("/account", cookie).WithContext(ctx)).Code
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
			close(release)
			if got := <-result; got != want {
				t.Fatalf("late result = %d, want %d", got, want)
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
	defer unblock()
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
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = lockTx.Rollback(cleanup)
	}()
	if _, err := lockTx.Exec(ctx, "LOCK TABLE identity_sessions IN SHARE MODE"); err != nil {
		t.Fatal(err)
	}
	results := make(chan int, 2)
	for _, s := range []*sessionReplica{a, b} {
		go func() {
			results <- send(s, get(session, cookie).WithContext(ctx)).Code
		}()
	}
	waitCtx, waitCancel := context.WithTimeout(ctx, 3*time.Second)
	defer waitCancel()
	pending := errors.New("waiting for two refresh claim waiters")
	var waiting int
	_, err = backoff.Retry(waitCtx, func() (struct{}, error) {
		if err := lockTx.QueryRow(waitCtx, `SELECT count(*) FROM pg_locks
			WHERE relation = 'identity_sessions'::regclass AND mode = 'RowExclusiveLock' AND NOT granted`).Scan(&waiting); err != nil {
			return struct{}{}, backoff.Permanent(err)
		}
		if waiting == 2 {
			return struct{}{}, nil
		}
		return struct{}{}, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(5*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatalf("expected two replicas racing on refresh claim, saw %d waiters: %v", waiting, err)
	}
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
		defer close(release)
		f.provider.FailNextHandshake(func() {
			close(arrived)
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
	f.provider.FailNextHandshake(func() {})
	f.check(t, a, cookie, false, 503)
	assertCleared(t)
	rotated := rotatedPair(t, f.provider)
	f.provider.Refresh(func(w http.ResponseWriter, r *http.Request) {
		if r.PostForm.Get("refresh_token") != f.provider.Latest().Refresh {
			t.Error("pre-send failure lost the token")
		}
		_ = json.MarshalWrite(w, rotated)
	})
	f.check(t, b, cookie, true, 200)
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
	arrived := make(chan struct{}, 1)
	release := make(chan struct{})
	f.provider.Refresh(func(w http.ResponseWriter, r *http.Request) {
		arrived <- struct{}{}
		select {
		case <-release:
			_ = json.MarshalWrite(w, rotated)
		case <-r.Context().Done():
			t.Error("provider refresh canceled when browser disconnected")
		}
	})
	reqCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan int, 1)
	go func() {
		done <- send(a, get(session, cookie).WithContext(reqCtx)).Code
	}()
	select {
	case <-arrived:
	case <-time.After(3 * time.Second):
		t.Fatal("refresh did not reach provider")
	}
	cancel()
	close(release)
	if code := <-done; code != 200 {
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
			f.check(t, a, cookie, true, tc.immediate)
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
		"issuer", "audience", "client", "subject", "sid", "signature", "expired",
		"broader-scope", "missing-scope", "nonce", "id-subject", "id-sid", "missing-refresh", "same-refresh",
	} {
		t.Run(name, func(t *testing.T) {
			cookie := f.login(t, s, "device-a")
			p := f.provider
			p.Advance(6 * time.Minute)
			pair := rotatedPair(t, p)
			want := 401
			switch name {
			case "issuer":
				pair.Access = p.SignAccess(t, map[string]any{"iss": "https://other.invalid"})
			case "audience":
				pair.Access = p.SignAccess(t, map[string]any{"aud": "other"})
			case "client":
				pair.Access = p.SignAccess(t, map[string]any{"client_id": "other"})
			case "subject":
				pair.Access = p.SignAccess(t, map[string]any{"sub": "other"})
			case "sid":
				pair.Access = p.SignAccess(t, map[string]any{"sid": "device-b"})
			case "signature":
				pair.Access = identitytest.New(t, "portal", "api", "write").SignAccess(t, map[string]any{"iss": p.Issuer})
			case "expired":
				pair.Access = p.SignAccess(t, map[string]any{"exp": p.Now().Unix()})
			case "broader-scope":
				pair.Access = p.SignAccess(t, map[string]any{"scope": "openid write admin"})
			case "missing-scope":
				pair.Access = p.SignAccess(t, map[string]any{"scope": "openid"})
				want = 403
			case "nonce":
				pair.ID = p.SignID(t, map[string]any{"nonce": "other"})
			case "id-subject":
				pair.ID = p.SignID(t, map[string]any{"sub": "other"})
			case "id-sid":
				pair.ID = p.SignID(t, map[string]any{"sid": "device-b"})
			case "missing-refresh":
				pair.Refresh = ""
			case "same-refresh":
				pair.Refresh = f.provider.Latest().Refresh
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
	f.provider.FailNextHandshake(func() {
		if _, err := f.pool.Exec(t.Context(), "DELETE FROM identity_sessions WHERE cookie_hash=$1", cookieHash(cookie)); err != nil {
			t.Error(err)
		}
	})
	f.check(t, s, cookie, false, 401)
}

func testRefreshLogsUnavailableOnExpiredAccessToken(t *testing.T) {
	f := newSessionTest(t)
	s := f.replica(t)
	cookie := f.login(t, s, "device-a")
	f.provider.Advance(6 * time.Minute)
	f.provider.Refresh(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	logs := logtest.NewCollector(t)
	f.check(t, s, cookie, false, 503)
	if !strings.Contains(logs.String(), `"action":"refresh"`) || !strings.Contains(logs.String(), `"outcome":"unavailable"`) {
		t.Fatalf("missing refresh unavailable log on expired access token: %s", logs.String())
	}
}

func testRefreshLeaseCoversInBudgetExchangeAndFinish(t *testing.T) {
	f := newSessionTest(t)
	f.cfg.RefreshTimeout = 300 * time.Millisecond
	s := f.replica(t)
	cookie := f.login(t, s, "device-a")
	f.provider.Advance(6 * time.Minute)
	rotated := rotatedPair(t, f.provider)
	var lease time.Duration
	f.provider.Refresh(func(w http.ResponseWriter, _ *http.Request) {
		if err := f.pool.QueryRow(t.Context(),
			"SELECT refreshing_until - clock_timestamp() FROM identity_sessions WHERE cookie_hash=$1", cookieHash(cookie)).Scan(&lease); err != nil {
			t.Error(err)
		}
		time.Sleep(200 * time.Millisecond)
		_ = json.MarshalWrite(w, rotated)
	})
	f.check(t, s, cookie, false, 200)
	if lease <= 2*f.cfg.RefreshTimeout {
		t.Fatalf("refresh lease %v did not leave headroom above 2*RefreshTimeout (%v)", lease, 2*f.cfg.RefreshTimeout)
	}
}
