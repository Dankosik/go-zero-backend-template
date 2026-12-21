//go:build auth

package browser

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zeromicro/go-zero/core/logx/logtest"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/identitytest"
)

func rotatedPair(t *testing.T, p *identitytest.Provider) identitytest.Tokens {
	t.Helper()
	return identitytest.Tokens{Access: p.SignAccess(t, nil), ID: p.SignID(t, nil), Refresh: "rotated", Type: "Bearer"}
}

func TestRefreshSingleSenderAndLogout(t *testing.T) {
	for _, action := range []string{"save", "logout", "backchannel"} {
		t.Run(action, func(t *testing.T) {
			f := newSessionTest(t)
			ctx := t.Context()
			a, b := f.replica(t), f.replica(t)
			cookie := f.login(t, a, "device-a", nil)
			f.provider.Advance(6 * time.Minute)
			rotated := rotatedPair(t, f.provider)
			arrived := make(chan struct{}, 2)
			release := make(chan struct{})
			f.provider.Refresh(func(w http.ResponseWriter, r *http.Request) {
				user, pass, ok := r.BasicAuth()
				if !ok || user != "portal" || pass != identitytest.Secret ||
					r.PostForm.Has("client_secret") || r.PostForm.Get("refresh_token") != "refresh-secret" {
					t.Error("invalid refresh request or client authentication")
				}
				arrived <- struct{}{}
				select {
				case <-release:
					_ = json.NewEncoder(w).Encode(rotated)
				case <-r.Context().Done():
				}
			})
			result := make(chan error, 1)
			go func() {
				account, _, err := a.load(ctx, cookie, true)
				if err == nil && account != f.account {
					t.Error("refresh changed the local account")
				}
				result <- err
			}()
			select {
			case <-arrived:
			case <-time.After(5 * time.Second):
				t.Fatal("refresh did not reach provider")
			}
			if a.pool.Stat().AcquiredConns() != 0 {
				t.Error("refresh held a database connection across provider I/O")
			}
			f.check(t, b, cookie, true, identity.ErrUnavailable)
			var want error
			switch action {
			case "logout":
				if refresh, unavailable, err := b.revoke(ctx, cookie, ""); err != nil || refresh != "" || !unavailable {
					t.Fatal("local logout failed or reused a pending token")
				}
				want = identity.ErrInvalid
			case "backchannel":
				id := identity.Principal{Issuer: f.provider.Issuer, Subject: "employee", SID: "device-a"}
				if err := b.revokeSID(ctx, id); err != nil {
					t.Fatal(err)
				}
				want = identity.ErrInvalid
			}
			close(release)
			if err := <-result; !errors.Is(err, want) {
				t.Fatalf("late result = %v, want %v", err, want)
			}
			f.check(t, b, cookie, false, want)
			if f.provider.Refreshes() != 1 {
				t.Fatal("refresh token sent more than once")
			}
			if action == "save" {
				if refresh, unavailable, err := b.revoke(ctx, cookie, ""); err != nil || unavailable || refresh != rotated.Refresh {
					t.Fatal("replica did not read the rotated token")
				}
			}
		})
	}
}

func TestRefreshConcurrentClaimRace(t *testing.T) {
	f := newSessionTest(t)
	ctx := t.Context()
	a, b := f.replica(t), f.replica(t)
	cookie := f.login(t, a, "device-a", nil)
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
			_ = json.NewEncoder(w).Encode(rotated)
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
	results := make(chan error, 2)
	for _, s := range []*Server{a, b} {
		go func() {
			_, _, err := s.load(ctx, cookie, false)
			results <- err
		}()
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		var waiting int
		if err := lockTx.QueryRow(ctx, `SELECT count(*) FROM pg_locks
			WHERE relation = 'identity_sessions'::regclass AND mode = 'RowExclusiveLock' AND NOT granted`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected two replicas racing on refresh claim, saw %d waiters", waiting)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err := lockTx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-arrived:
	case <-time.After(3 * time.Second):
		t.Fatal("winning replica did not reach provider")
	}
	first := <-results
	if !errors.Is(first, identity.ErrUnavailable) {
		t.Fatalf("losing replica error = %v, want ErrUnavailable", first)
	}
	unblock()
	if second := <-results; second != nil {
		t.Fatalf("winning replica error = %v, want nil", second)
	}
	if f.provider.Refreshes() != 1 {
		t.Fatalf("provider received %d refresh submissions, want 1", f.provider.Refreshes())
	}
	f.check(t, b, cookie, false, nil)
	if refresh, unavailable, err := b.revoke(ctx, cookie, ""); err != nil || unavailable || refresh != rotated.Refresh {
		t.Fatalf("rotated token missing after claim race: %v", err)
	}
}

func TestRefreshBeforeSend(t *testing.T) {
	f := newSessionTest(t)
	b := f.replica(t)
	f.cfg.RefreshTimeout = 500 * time.Millisecond
	a := f.replica(t)
	cookie := f.login(t, a, "device-a", nil)
	f.provider.Advance(6 * time.Minute)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	a.oauth.Endpoint.TokenURL = "https://" + l.Addr().String() + "/token"
	assertCleared := func(t *testing.T) {
		t.Helper()
		var cleared bool
		if err := f.pool.QueryRow(t.Context(),
			"SELECT refreshing_until IS NULL FROM identity_sessions WHERE cookie_hash=$1", cookieHash(cookie)).Scan(&cleared); err != nil || !cleared {
			t.Fatalf("refresh claim remained set after pre-send failure (%v)", err)
		}
	}
	t.Run("handshake timeout", func(t *testing.T) {
		accepted := make(chan net.Conn, 1)
		go func() {
			conn, err := l.Accept()
			if err == nil {
				accepted <- conn
			}
			close(accepted)
		}()
		defer func() {
			_ = l.Close()
			if conn := <-accepted; conn != nil {
				_ = conn.Close()
			}
		}()
		f.check(t, a, cookie, false, identity.ErrUnavailable)
		select {
		case conn, ok := <-accepted:
			if !ok || conn == nil {
				t.Fatal("refresh never reached stalled TLS listener")
			}
			_ = conn.Close()
		case <-time.After(time.Second):
			t.Fatal("refresh never dialed stalled TLS listener")
		}
		assertCleared(t)
	})
	f.check(t, a, cookie, false, identity.ErrUnavailable)
	assertCleared(t)
	rotated := rotatedPair(t, f.provider)
	f.provider.Refresh(func(w http.ResponseWriter, r *http.Request) {
		if r.PostForm.Get("refresh_token") != "refresh-secret" {
			t.Error("pre-send failure lost the token")
		}
		_ = json.NewEncoder(w).Encode(rotated)
	})
	f.check(t, b, cookie, true, nil)
	if f.provider.Refreshes() != 1 {
		t.Fatal("expected one submission after recovery")
	}
}

func TestRefreshSurvivesCallerCancellationAfterClaim(t *testing.T) {
	f := newSessionTest(t)
	a, b := f.replica(t), f.replica(t)
	cookie := f.login(t, a, "device-a", nil)
	f.provider.Advance(6 * time.Minute)
	rotated := rotatedPair(t, f.provider)
	arrived := make(chan struct{}, 1)
	release := make(chan struct{})
	f.provider.Refresh(func(w http.ResponseWriter, r *http.Request) {
		arrived <- struct{}{}
		select {
		case <-release:
			_ = json.NewEncoder(w).Encode(rotated)
		case <-r.Context().Done():
			t.Error("provider refresh canceled when browser disconnected")
		}
	})
	reqCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, _, err := a.load(reqCtx, cookie, false)
		done <- err
	}()
	select {
	case <-arrived:
	case <-time.After(3 * time.Second):
		t.Fatal("refresh did not reach provider")
	}
	cancel()
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("refresh failed after caller disconnect: %v", err)
	}
	f.check(t, b, cookie, false, nil)
	if f.provider.Refreshes() != 1 {
		t.Fatal("expected one refresh submission")
	}
	if refresh, unavailable, err := b.revoke(t.Context(), cookie, ""); err != nil || unavailable || refresh != rotated.Refresh {
		t.Fatalf("rotated token was not preserved after caller disconnect: %v", err)
	}
}

func TestRefreshFallbackRechecksTrust(t *testing.T) {
	for _, failure := range []string{"before-send", "after-send"} {
		t.Run(failure, func(t *testing.T) {
			f := newSessionTest(t)
			s := f.replica(t)
			cookie := f.login(t, s, "device-a", nil)
			p := f.provider
			p.Advance(4 * time.Minute)
			pair := rotatedPair(t, p)
			loseTrust := func() {
				p.Advance(10 * time.Second)
				p.Down(true)
			}
			if failure == "before-send" {
				listener, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				s.oauth.Endpoint.TokenURL = "https://" + listener.Addr().String() + "/token"
				done := make(chan struct{})
				go func() {
					defer close(done)
					conn, err := listener.Accept()
					if err != nil {
						t.Error(err)
						return
					}
					loseTrust()
					conn.Close()
				}()
				defer func() { listener.Close(); <-done }()
			} else {
				p.Refresh(func(w http.ResponseWriter, _ *http.Request) {
					loseTrust()
					_ = json.NewEncoder(w).Encode(pair)
				})
			}
			f.check(t, s, cookie, true, identity.ErrUnavailable)
			p.Down(false)
			p.Refresh(func(w http.ResponseWriter, _ *http.Request) { _ = json.NewEncoder(w).Encode(pair) })
			b := f.replica(t)
			f.check(t, b, cookie, false, nil)
			if p.Refreshes() != 1 {
				t.Fatal("expected exactly one submitted refresh after trust recovered")
			}
			if failure == "after-send" {
				p.Advance(time.Minute)
				f.check(t, b, cookie, false, identity.ErrInvalid)
			}
		})
	}
}

func TestRefreshAfterSigningKeyRetirement(t *testing.T) {
	f := newSessionTest(t)
	a := f.replica(t)
	cookie := f.login(t, a, "device-a", nil)
	f.provider.RetireSigningKey(t)
	key := make([]byte, 32)
	rand.Read(key)
	f.cfg.ActiveKey, f.cfg.Keys["v2"] = "v2", key
	b := f.replica(t)
	f.check(t, b, cookie, false, identity.ErrInvalid)
	if f.provider.Refreshes() != 0 {
		t.Fatal("accepted a still-current token signed by a retired key")
	}
	f.provider.Advance(6 * time.Minute)
	f.provider.Down(true)
	f.check(t, f.replica(t), cookie, false, identity.ErrUnavailable)
	f.provider.Down(false)
	pair := rotatedPair(t, f.provider)
	f.provider.Refresh(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(pair)
	})
	f.check(t, b, cookie, true, nil)
	delete(f.cfg.Keys, "v1")
	f.check(t, f.replica(t), cookie, false, nil)
	if f.provider.Refreshes() != 1 {
		t.Fatal("unexpected refresh count across signing and storage key changes")
	}
}

func TestRefreshProviderFailures(t *testing.T) {
	for _, tc := range []struct {
		name      string
		elapsed   time.Duration
		immediate error
	}{
		{"invalid-grant", 4 * time.Minute, identity.ErrInvalid},
		{"lost-response", 6 * time.Minute, identity.ErrInvalid},
		{"unavailable", 6 * time.Minute, identity.ErrUnavailable},
		{"still-valid", 4 * time.Minute, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSessionTest(t)
			a := f.replica(t)
			cookie := f.login(t, a, "device-a", nil)
			f.provider.Advance(tc.elapsed)
			f.provider.Refresh(func(w http.ResponseWriter, r *http.Request) {
				switch tc.name {
				case "invalid-grant":
					w.WriteHeader(400)
					_, _ = w.Write([]byte(`{"error":"invalid_grant","error_description":"provider-secret"}`))
				case "lost-response":
					panic(http.ErrAbortHandler)
				default:
					w.WriteHeader(503)
				}
			})
			f.check(t, a, cookie, true, tc.immediate)
			b := f.replica(t)
			if tc.name == "still-valid" {
				f.check(t, b, cookie, false, nil)
				f.provider.Advance(time.Minute)
			}
			f.check(t, b, cookie, false, identity.ErrInvalid)
			if f.provider.Refreshes() != 1 {
				t.Fatal("an already submitted refresh token was retried")
			}
		})
	}
}

func TestRefreshRejectsChangedGrants(t *testing.T) {
	f := newSessionTest(t)
	s := f.replica(t)
	for _, name := range []string{"issuer", "audience", "client", "subject", "sid", "signature", "expired",
		"broader-scope", "missing-scope", "nonce", "id-subject", "id-sid", "missing-refresh", "same-refresh"} {
		t.Run(name, func(t *testing.T) {
			cookie := f.login(t, s, "device-a", nil)
			p := f.provider
			p.Advance(6 * time.Minute)
			pair := rotatedPair(t, p)
			want := identity.ErrInvalid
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
				want = ErrForbidden
			case "nonce":
				pair.ID = p.SignID(t, map[string]any{"nonce": "other"})
			case "id-subject":
				pair.ID = p.SignID(t, map[string]any{"sub": "other"})
			case "id-sid":
				pair.ID = p.SignID(t, map[string]any{"sid": "device-b"})
			case "missing-refresh":
				pair.Refresh = ""
			case "same-refresh":
				pair.Refresh = "refresh-secret"
			}
			before := p.Refreshes()
			p.Refresh(func(w http.ResponseWriter, _ *http.Request) { _ = json.NewEncoder(w).Encode(pair) })
			f.check(t, s, cookie, true, want)
			f.check(t, s, cookie, false, identity.ErrInvalid)
			if p.Refreshes() != before+1 {
				t.Fatal("unexpected submission count")
			}
		})
	}
}

func TestRefreshBeforeSendReturnsInvalidWhenSessionRevoked(t *testing.T) {
	f := newSessionTest(t)
	f.cfg.RefreshTimeout = 400 * time.Millisecond
	s := f.replica(t)
	cookie := f.login(t, s, "device-a", nil)
	f.provider.Advance(4 * time.Minute)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	s.oauth.Endpoint.TokenURL = "https://" + l.Addr().String() + "/token"
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, err := l.Accept()
		if err != nil {
			return
		}
		_, _ = f.pool.Exec(t.Context(), "DELETE FROM identity_sessions WHERE cookie_hash=$1", cookieHash(cookie))
		_ = conn.Close()
	}()
	f.check(t, s, cookie, false, identity.ErrInvalid)
	<-done
}

func TestRefreshLogsUnavailableOnExpiredAccessToken(t *testing.T) {
	f := newSessionTest(t)
	s := f.replica(t)
	cookie := f.login(t, s, "device-a", nil)
	f.provider.Advance(6 * time.Minute)
	f.provider.Refresh(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	logs := logtest.NewCollector(t)
	f.check(t, s, cookie, false, identity.ErrUnavailable)
	if !strings.Contains(logs.String(), `"action":"refresh"`) || !strings.Contains(logs.String(), `"outcome":"unavailable"`) {
		t.Fatalf("missing refresh unavailable log on expired access token: %s", logs.String())
	}
}

func TestRefreshLeaseCoversInBudgetExchangeAndFinish(t *testing.T) {
	f := newSessionTest(t)
	f.cfg.RefreshTimeout = 300 * time.Millisecond
	s := f.replica(t)
	cookie := f.login(t, s, "device-a", nil)
	f.provider.Advance(6 * time.Minute)
	rotated := rotatedPair(t, f.provider)
	var lease time.Duration
	f.provider.Refresh(func(w http.ResponseWriter, _ *http.Request) {
		if err := f.pool.QueryRow(t.Context(),
			"SELECT refreshing_until - clock_timestamp() FROM identity_sessions WHERE cookie_hash=$1", cookieHash(cookie)).Scan(&lease); err != nil {
			t.Error(err)
		}
		time.Sleep(200 * time.Millisecond)
		_ = json.NewEncoder(w).Encode(rotated)
	})
	f.check(t, s, cookie, false, nil)
	if lease <= 2*f.cfg.RefreshTimeout {
		t.Fatalf("refresh lease %v did not leave headroom above 2*RefreshTimeout (%v)", lease, 2*f.cfg.RefreshTimeout)
	}
}
