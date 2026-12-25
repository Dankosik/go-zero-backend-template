//go:build keycloak

package keycloak_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/rest"

	"example.com/backend/examples/browser-confirm"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/tests/fixtures/oidc"
)

const (
	before           = 10 * time.Second
	snapshotInterval = 50 * time.Millisecond
	snapshotAge      = time.Second
)

type replica struct {
	http.Handler
	trust     *identity.Trust
	pool      *pgxpool.Pool
	closeOnce sync.Once
}

func (app *replica) close() {
	app.closeOnce.Do(func() {
		app.trust.Close()
		app.pool.Close()
	})
}

func (app *replica) session(cookie string) int {
	r := httptest.NewRequest(http.MethodGet, "/auth/session", http.NoBody)
	r.AddCookie(&http.Cookie{Name: identity.SessionCookie, Value: cookie})
	w := httptest.NewRecorder()
	app.ServeHTTP(w, r)
	return w.Code
}

func (app *replica) bearerCode(t *testing.T, token string) int {
	t.Helper()
	auth, err := identity.Bearer(app.trust, identity.Profile{ClientID: clientA, Audience: "invitations-api"}, "read")
	check(t, err)
	r := httptest.NewRequest(http.MethodGet, "/v1/read", http.NoBody)
	r.Header.Set("Authorization", "Bearer "+token)
	w := httptest.NewRecorder()
	auth.Middleware(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) })(w, r)
	return w.Code
}

func (app *replica) bearer(t *testing.T, token string, want int) {
	t.Helper()
	if got := app.bearerCode(t, token); got != want {
		t.Fatalf("Bearer HTTP %d, want %d", got, want)
	}
}

type replicaCluster struct {
	slots  [2]atomic.Pointer[replica]
	active atomic.Uint32

	mu    sync.Mutex
	owned []*replica
}

func (c *replicaCluster) mount(t *testing.T, k *realm, db *pgxpool.Pool, key []byte) *replica {
	t.Helper()
	pool, err := pgxpool.NewWithConfig(t.Context(), db.Config())
	check(t, err)
	trust, err := identity.NewTrust(identity.Config{
		Issuer: k.URL + "/realms/p15", Roots: k.roots, MaxAge: snapshotAge,
		RefreshInterval: snapshotInterval, Timeout: 1800 * time.Millisecond, MaxBytes: 1 << 18,
	})
	if err != nil {
		pool.Close()
		check(t, err)
	}
	cfg := browser.Config{
		ClientID: clientA, Audience: "invitations-api", Scope: "read", ClientSecret: k.secret[clientA], Origin: k.origin,
		ActiveKey: "current", Keys: map[string][]byte{"current": key}, IdleTTL: time.Minute, AbsoluteTTL: 5 * time.Minute,
		AttemptTTL: time.Minute, RefreshBefore: before, RefreshTimeout: 1800 * time.Millisecond,
	}
	localCfg := local.Config{Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 2000, MaxConcurrent: 32, MaxBytes: 4096}
	server, err := browserconfirm.New(localCfg, cfg, trust, pool)
	if err != nil {
		trust.Close()
		pool.Close()
		check(t, err)
	}
	router, err := rest.NewServerless(server.Routes)
	if err != nil {
		trust.Close()
		pool.Close()
		check(t, err)
	}
	r := &replica{Handler: http.HandlerFunc(router.Serve), trust: trust, pool: pool}
	c.mu.Lock()
	c.owned = append(c.owned, r)
	c.mu.Unlock()
	return r
}

func (c *replicaCluster) setSlot(idx int, r *replica) {
	c.slots[idx].Store(r)
}

func (c *replicaCluster) slot(idx int) *replica {
	return c.slots[idx].Load()
}

func (c *replicaCluster) current() *replica {
	return c.slots[c.active.Load()].Load()
}

func (c *replicaCluster) setActive(idx uint32) {
	c.active.Store(idx)
}

func (c *replicaCluster) all() []*replica {
	return []*replica{c.slot(0), c.slot(1)}
}

func (c *replicaCluster) closeAll() {
	c.mu.Lock()
	owned := c.owned
	c.owned = nil
	c.mu.Unlock()
	for _, r := range owned {
		r.close()
	}
}

type journeyEnv struct {
	pool            *pgxpool.Pool
	k               *realm
	subject         string
	account         uuid.UUID
	key             []byte
	cluster         *replicaCluster
	browser         *browserDriver
	crossSite       atomic.Bool
	missingBinding  atomic.Bool
	notification    atomic.Pointer[string]
	notificationErr atomic.Pointer[error]
}

func (e *journeyEnv) denied(t *testing.T, cookie string) {
	t.Helper()
	if cookie == "" {
		t.Fatal("empty replay")
	}
	for i, app := range e.cluster.all() {
		if status := app.session(cookie); status != 401 {
			t.Fatalf("revoked session on replica %d: HTTP %d", i, status)
		}
	}
}

func (e *journeyEnv) access(t *testing.T, p *pair) identity.Access {
	t.Helper()
	profile := identity.Profile{ClientID: clientA, Audience: "invitations-api"}
	a, err := e.cluster.slot(0).trust.Access(t.Context(), p.Access, profile)
	check(t, err)
	if a.Subject != e.subject || a.SID == "" {
		t.Fatal("incorrect Keycloak subject or absent session")
	}
	return a
}

func waitUntil(t *testing.T, deadline time.Time) {
	t.Helper()
	d := time.Until(deadline)
	if d <= 0 {
		return
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	}
}

func TestKeycloak(t *testing.T) {
	if os.Getenv("P15_DATABASE_URL") == "" {
		t.Fatal("set P15_DATABASE_URL for a disposable database")
	}
	pool := identitytest.Pool(t)
	const sql = "internal/platform/identity/browser/"
	identitytest.Apply(t, pool, sql+"schema.sql", sql+"attempts.sql", "examples/browser-confirm/migrations/00001_browser_confirm.sql")

	cluster := &replicaCluster{}

	env := &journeyEnv{pool: pool, cluster: cluster}
	mux := http.NewServeMux()
	mux.HandleFunc("/", env.serveMux)

	k := start(t, mux)
	t.Cleanup(cluster.closeAll)
	env.k = k
	env.subject = k.provision(t)
	env.account = uuid.New()
	_, err := pool.Exec(t.Context(), "INSERT INTO employees(account_id,issuer,subject) VALUES($1,$2,$3)", env.account, k.URL+"/realms/p15", env.subject)
	check(t, err)
	env.key = make([]byte, 32)
	_, err = rand.Read(env.key)
	check(t, err)

	cluster.setSlot(0, cluster.mount(t, k, pool, env.key))
	cluster.setSlot(1, cluster.mount(t, k, pool, env.key))
	env.browser = openBrowser(t, k, env.account.String())

	first, local, other := env.testLoginRestartAndRefresh(t)
	env.testLocalAndSSOLogout(t, first, local, other)
	fresh, logoutToken, expires := env.testBackchannelRevocationDuringRefresh(t)
	k.rotation(t, env.browser, cluster.all(), fresh, logoutToken, expires)
}

func (e *journeyEnv) serveMux(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/", "/other":
		w.Header().Set("Content-Type", "text/html")
		_, _ = io.WriteString(w, `<form action="/auth/logout/sso" method="POST"><button id="sso">Sign out</button></form>`)
		return
	case "/favicon.ico":
		w.WriteHeader(http.StatusNoContent)
		return
	case "/auth/callback":
		if _, err := r.Cookie("__Host-authorization"); err != nil {
			e.missingBinding.Store(true)
		}
		if r.Header.Get("Sec-Fetch-Site") == "cross-site" {
			e.crossSite.Store(true)
		}
	case "/auth/backchannel-logout":
		body, err := io.ReadAll(r.Body)
		if err != nil {
			e.notificationErr.CompareAndSwap(nil, &err)
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		form, err := url.ParseQuery(string(body))
		if err != nil {
			e.notificationErr.CompareAndSwap(nil, &err)
		}
		raw := form.Get("logout_token")
		e.notification.Store(&raw)
	}
	e.cluster.current().ServeHTTP(w, r)
}

func (e *journeyEnv) testLoginRestartAndRefresh(t *testing.T) (string, *pair, *pair) {
	t.Helper()
	e.browser.anonymous(t, 0)
	first := e.browser.login(t, 0)
	if e.missingBinding.Load() {
		t.Fatal("missing browser binding")
	}
	if !e.crossSite.Load() {
		t.Fatal("expected cross-site form return")
	}
	initial := e.k.tokens.Load()
	e.browser.confirmWrite(t, 0)
	e.cluster.setActive(1)
	e.cluster.slot(0).close()
	e.browser.confirmWrite(t, 0)
	restarted := e.cluster.mount(t, e.k, e.pool, e.key)
	e.cluster.setSlot(0, restarted)
	if restarted.session(first) != 200 {
		t.Fatal("session lost during restart")
	}
	waitUntil(t, e.access(t, initial).ExpiresAt.Add(-before))
	e.browser.confirmWrite(t, 0)
	local := e.k.tokens.Load()
	if local.Refresh == initial.Refresh || local.Refresh == "" {
		t.Fatal("no refresh rotation")
	}
	other := e.k.other(t, e.browser, true)
	b, err := restarted.trust.Access(t.Context(), other.Access, identity.Profile{ClientID: clientB, Audience: "other-api"})
	check(t, err)
	if b.Subject != e.subject || b.SID != e.access(t, local).SID {
		t.Fatal("other client did not share the SSO session")
	}
	restarted.bearer(t, other.Access, 401)
	restarted.bearer(t, local.ID, 401)
	return first, local, other
}

func (e *journeyEnv) testLocalAndSSOLogout(t *testing.T, first string, local, other *pair) {
	t.Helper()
	r0 := e.cluster.slot(0)
	e.browser.localLogout(t, 0)
	e.denied(t, first)
	e.k.refresh(t, clientA, local, false)
	e.k.refresh(t, clientB, other, true)
	r0.bearer(t, local.Access, 204)
	e.k.other(t, e.browser, true)
	t.Log("Local logout denied the old cookie and refresh. Second client refreshed, prompt=none succeeded and the JWT was still valid.")

	interrupted := e.browser.silentLogin(t, 0)
	if interrupted == first {
		t.Fatal("reused session cookie")
	}
	e.browser.confirmWrite(t, 0)
	e.browser.interruptSSOLogout(t, 0)
	e.denied(t, interrupted)

	ssoCookie := e.browser.silentLogin(t, 0)
	current := e.k.tokens.Load()
	other = e.k.other(t, e.browser, true)
	e.browser.ssoLogout(t, 0)
	e.denied(t, ssoCookie)
	e.k.refresh(t, clientA, current, false)
	e.k.refresh(t, clientB, other, false)
	e.k.other(t, e.browser, false)
	r0.bearer(t, current.Access, 204)

	waitUntil(t, e.access(t, current).ExpiresAt)
	pollCtx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	pending := errors.New("waiting for access token expiry")
	_, err := backoff.Retry(pollCtx, func() (struct{}, error) {
		if r0.bearerCode(t, current.Access) == http.StatusUnauthorized && r0.bearerCode(t, local.Access) == http.StatusUnauthorized {
			return struct{}{}, nil
		}
		return struct{}{}, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(20*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatal("expired access token still accepted after expiry")
	}
	t.Log("Confirmed SSO logout ended both refresh grants and prompt=none. Previously issued access worked until expiry.")
}

func (e *journeyEnv) testBackchannelRevocationDuringRefresh(t *testing.T) (*pair, string, time.Time) {
	t.Helper()
	e.cluster.setActive(0)
	a := e.browser.login(t, 0)
	original := e.k.tokens.Load()
	issuedA := e.access(t, original)
	e.browser.confirmWrite(t, 0)
	e.cluster.setActive(1)
	e.browser.login(t, 1)
	issuedB := e.access(t, e.k.tokens.Load())
	if issuedA.SID == issuedB.SID {
		t.Fatal("devices shared a Keycloak session")
	}
	e.notification.Store(nil)
	waitUntil(t, issuedA.ExpiresAt.Add(-before))

	gate := &pause{received: make(chan struct{}), release: make(chan struct{})}
	e.k.hold.Store(gate)
	unblock := sync.OnceFunc(func() { close(gate.release) })
	result := make(chan int, 1)
	r0 := e.cluster.slot(0)
	var wg sync.WaitGroup
	wg.Go(func() {
		defer close(result)
		result <- r0.session(a)
	})
	func() {
		defer func() {
			unblock()
			wg.Wait()
			if status, ok := <-result; ok && status != 401 {
				t.Errorf("late refresh returned HTTP %d", status)
			}
		}()
		select {
		case <-gate.received:
		case status := <-result:
			t.Fatalf("no successful refresh to hold: HTTP %d", status)
		}
		delayed := e.k.tokens.Load()
		if delayed.Refresh == original.Refresh || delayed.Refresh == "" || e.access(t, delayed).SID != issuedA.SID {
			t.Fatal("wrong refresh result in flight")
		}
		e.k.api(t, "DELETE", "/p15/sessions/"+issuedA.SID, nil, nil)
		if err := e.notificationErr.Load(); err != nil {
			t.Fatalf("backchannel notification error: %v", *err)
		}
		if e.notification.Load() == nil {
			t.Fatal("missing back-channel logout")
		}
		e.denied(t, a)
	}()
	if gate.aborted.Load() {
		t.Fatal("refresh canceled before release")
	}
	e.denied(t, a)
	e.browser.confirmWrite(t, 1)
	e.browser.login(t, 0)
	fresh := e.k.tokens.Load()
	freshAccess := e.access(t, fresh)
	if freshAccess.SID == issuedA.SID {
		t.Fatal("new login reused revoked sid")
	}
	logoutToken := *e.notification.Load()
	form := url.Values{"logout_token": {logoutToken}}
	r := httptest.NewRequest(http.MethodPost, "/auth/backchannel-logout", bytes.NewBufferString(form.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	w := httptest.NewRecorder()
	r0.ServeHTTP(w, r)
	if w.Code != 200 {
		t.Fatalf("duplicate notification HTTP %d", w.Code)
	}
	e.browser.confirmWrite(t, 0)
	e.browser.confirmWrite(t, 1)
	var count int
	check(t, e.pool.QueryRow(t.Context(), "SELECT count(*) FROM confirmations WHERE account_id=$1 AND value=5", e.account).Scan(&count))
	if count != 8 {
		t.Fatalf("got %d committed writes, want 8", count)
	}
	t.Log("An administrator revoked device A during successful refresh. Device B and the new login survived a delayed repeat.")
	return fresh, logoutToken, freshAccess.ExpiresAt
}
