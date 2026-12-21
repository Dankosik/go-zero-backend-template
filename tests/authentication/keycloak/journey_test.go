//go:build keycloak

package keycloak_test

import (
	"bytes"
	"crypto/rand"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/identity/identitytest"
	"example.com/backend/internal/platform/local"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/adoption/testdata/invitations"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/rest"
)

const before = 10 * time.Second

type replica struct {
	http.Handler
	trust *identity.Trust
}

func mount(t *testing.T, k *realm, pool *pgxpool.Pool, key []byte) replica {
	trust, err := identity.NewTrust(identity.Config{Issuer: k.URL + "/realms/p15", Roots: k.roots, MaxAge: time.Second,
		RefreshInterval: 50 * time.Millisecond, Timeout: 1800 * time.Millisecond, MaxBytes: 1 << 18})
	check(t, err)
	t.Cleanup(trust.Close)
	cfg := browser.Config{ClientID: clientA, Audience: "invitations-api", Scope: "read", ClientSecret: k.secret[clientA], Origin: k.origin,
		ActiveKey: "current", Keys: map[string][]byte{"current": key}, IdleTTL: time.Minute, AbsoluteTTL: 5 * time.Minute,
		AttemptTTL: time.Minute, RefreshBefore: before, RefreshTimeout: 1800 * time.Millisecond}
	c := local.Config{Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 2000, MaxConcurrent: 32, MaxBytes: 4096}
	server, err := invitations.New(c, cfg, trust, pool)
	check(t, err)
	router, err := rest.NewServerless(server)
	check(t, err)
	mounted := &http.Server{Handler: http.HandlerFunc(router.Serve)}
	web.Options(c)(mounted)
	return replica{mounted.Handler, trust}
}

func (app replica) session(cookie string) int {
	r := httptest.NewRequest("GET", "/auth/session", nil)
	r.AddCookie(&http.Cookie{Name: identity.SessionCookie, Value: cookie})
	w := httptest.NewRecorder()
	app.ServeHTTP(w, r)
	return w.Code
}

func (app replica) bearer(t *testing.T, token string, want int) {
	t.Helper()
	auth, err := identity.Bearer(app.trust, identity.Profile{ClientID: clientA, Audience: "invitations-api"}, "read")
	check(t, err)
	r := httptest.NewRequest("GET", "/v1/read", nil)
	r.Header.Set("Authorization", "Bearer "+token)
	w := httptest.NewRecorder()
	auth(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) })(w, r)
	if w.Code != want {
		t.Fatalf("Bearer HTTP %d, want %d", w.Code, want)
	}
}

func TestKeycloak(t *testing.T) {
	if os.Getenv("P15_DATABASE_URL") == "" {
		t.Fatal("set P15_DATABASE_URL for a disposable database")
	}
	pool := identitytest.Pool(t)
	identitytest.Apply(t, pool, "../../../internal/platform/identity/browser/schema.sql", "../../../internal/platform/identity/browser/attempts.sql", "../../adoption/testdata/invitations/schema.sql")
	second, err := pgxpool.NewWithConfig(t.Context(), pool.Config())
	check(t, err)
	t.Cleanup(second.Close)
	mux := http.NewServeMux()
	k := start(t, mux)
	subject := k.provision(t)
	account := uuid.New()
	_, err = pool.Exec(t.Context(), "INSERT INTO employees(account_id,issuer,subject) VALUES($1,$2,$3)", account, k.URL+"/realms/p15", subject)
	check(t, err)
	key := make([]byte, 32)
	_, err = rand.Read(key)
	check(t, err)
	replicas := []replica{mount(t, k, pool, key), mount(t, k, second, key)}
	var target atomic.Uint32
	var notification atomic.Pointer[string]
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/", "/other":
			w.Header().Set("Content-Type", "text/html")
			_, _ = io.WriteString(w, `<form action="/auth/logout/sso" method="POST"><button id="sso">Sign out</button></form>`)
			return
		case "/favicon.ico":
			w.WriteHeader(204)
			return
		case "/auth/callback":
			if _, err := r.Cookie("__Host-authorization"); err != nil || (r.Header.Get("Sec-Fetch-Site") != "cross-site" && r.Header.Get("Sec-Fetch-Site") != "none") {
				t.Error("missing cross-site return or browser binding")
			}
		case "/auth/backchannel-logout":
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Error("reading notification")
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
			form, err := url.ParseQuery(string(body))
			if err != nil {
				t.Error("decoding notification")
			}
			raw := form.Get("logout_token")
			notification.Store(&raw)
		}
		replicas[target.Load()].ServeHTTP(w, r)
	})
	denied := func(cookie string) {
		t.Helper()
		if cookie == "" {
			t.Fatal("empty replay")
		}
		for i, app := range replicas {
			if status := app.session(cookie); status != 401 {
				t.Fatalf("revoked session on replica %d: HTTP %d", i, status)
			}
		}
	}
	run := open(t, k, account.String())
	run("0", "anonymous", "")
	first := run("0", "login", "")["cookie"]
	initial := k.tokens.Load()
	run("0", "write", "")
	target.Store(1)
	run("0", "write", "")
	profile := identity.Profile{ClientID: clientA, Audience: "invitations-api"}
	access := func(p *pair) identity.Access {
		t.Helper()
		a, err := replicas[0].trust.Access(t.Context(), p.Access, profile)
		check(t, err)
		if a.Subject != subject || a.SID == "" {
			t.Fatal("incorrect Keycloak subject or absent session")
		}
		return a
	}
	time.Sleep(time.Until(access(initial).ExpiresAt.Add(-before)))
	run("0", "write", "")
	local := k.tokens.Load()
	if local.Refresh == initial.Refresh || local.Refresh == "" {
		t.Fatal("no refresh rotation")
	}
	other := k.other(t, run, true)
	replicas[0].bearer(t, other.Access, 401)
	replicas[0].bearer(t, local.ID, 401)
	run("0", "local", "")
	denied(first)
	k.refresh(t, clientA, local, false)
	k.refresh(t, clientB, other, true)
	replicas[0].bearer(t, local.Access, 204)
	k.other(t, run, true)
	t.Log("Local logout denied the old cookie and refresh. Second client refreshed, prompt=none succeeded and the JWT was still valid.")
	interrupted := run("0", "silent", "")["cookie"]
	if interrupted == first {
		t.Fatal("reused session cookie")
	}
	run("0", "write", "")
	run("0", "interrupt", "")
	denied(interrupted)
	sso := run("0", "silent", "")["cookie"]
	current := k.tokens.Load()
	other = k.other(t, run, true)
	run("0", "sso", "")
	denied(sso)
	k.refresh(t, clientA, current, false)
	k.refresh(t, clientB, other, false)
	k.other(t, run, false)
	replicas[0].bearer(t, current.Access, 204)
	time.Sleep(time.Until(access(current).ExpiresAt))
	replicas[0].bearer(t, current.Access, 401)
	replicas[0].bearer(t, local.Access, 401)
	t.Log("Confirmed SSO logout ended both refresh grants and prompt=none. Previously issued access worked until expiry.")

	target.Store(0)
	a := run("0", "login", "")["cookie"]
	issuedA := access(k.tokens.Load())
	run("0", "write", "")
	target.Store(1)
	run("1", "login", "")
	issuedB := access(k.tokens.Load())
	if issuedA.SID == issuedB.SID {
		t.Fatal("devices shared a Keycloak session")
	}
	notification.Store(nil)
	time.Sleep(time.Until(issuedA.ExpiresAt.Add(-before)))
	gate := &pause{make(chan struct{}), make(chan struct{})}
	k.hold.Store(gate)
	result := make(chan int, 1)
	go func() { result <- replicas[0].session(a) }()
	select {
	case <-gate.received:
	case status := <-result:
		t.Fatalf("no successful refresh to hold: HTTP %d", status)
	}
	func() {
		defer close(gate.release)
		k.api(t, "DELETE", "/p15/sessions/"+issuedA.SID, nil, nil)
		if notification.Load() == nil {
			t.Fatal("missing back-channel logout")
		}
		denied(a)
	}()
	if status := <-result; status != 401 {
		t.Fatalf("late refresh returned HTTP %d", status)
	}
	denied(a)
	run("1", "write", "")
	run("0", "login", "")
	fresh := k.tokens.Load()
	if access(fresh).SID == issuedA.SID {
		t.Fatal("new login reused revoked sid")
	}
	form := url.Values{"logout_token": {*notification.Load()}}
	r := httptest.NewRequest("POST", "/auth/backchannel-logout", bytes.NewBufferString(form.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	w := httptest.NewRecorder()
	replicas[0].ServeHTTP(w, r)
	if w.Code != 200 {
		t.Fatalf("duplicate notification HTTP %d", w.Code)
	}
	run("0", "write", "")
	run("1", "write", "")
	var count int
	check(t, pool.QueryRow(t.Context(), "SELECT count(*) FROM confirmations WHERE account_id=$1 AND value=5", account).Scan(&count))
	if count != 8 {
		t.Fatalf("got %d committed writes, want 8", count)
	}
	t.Log("An administrator revoked device A during successful refresh. Device B and the new login survived a delayed repeat.")
	k.rotation(t, run, replicas, fresh, *notification.Load())
}
