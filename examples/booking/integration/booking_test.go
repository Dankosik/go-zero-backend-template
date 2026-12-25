//go:build integration

package booking_test

import (
	"context"
	"crypto/rand"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/rest"

	"example.com/backend/examples/booking"
	bookingsite "example.com/backend/examples/booking/site"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/tests/fixtures/oidc"
)

const (
	origin    = "https://booking.example.test"
	subject   = "new-customer"
	operation = "/v1/reservations/count"
)

func TestBooking(t *testing.T) {
	setupDatabase(t)
	pool := identitytest.Pool(t)
	const sql = "internal/platform/identity/browser/"
	identitytest.Apply(t, pool, sql+"schema.sql", sql+"attempts.sql", "examples/booking/migrations/00001_booking.sql")
	p, trust := issuer(t)
	key := make([]byte, 32)
	_, err := rand.Read(key)
	check(t, err)
	cfg := browser.Config{
		Origin: origin, ClientID: "booking-web", Audience: "booking-api", Scope: "booking.read",
		ClientSecret: identitytest.Secret, Now: p.Now, ActiveKey: "v1", Keys: map[string][]byte{"v1": key},
		IdleTTL: 15 * time.Minute, AbsoluteTTL: time.Hour, AttemptTTL: time.Minute,
		RefreshBefore: time.Minute, RefreshTimeout: time.Second,
	}
	c := local.Config{
		Profile: "local", ListenOn: "127.0.0.1:8080", MaxConcurrent: 8,
		TimeoutMillis: 2000, MaxBytes: 4096,
	}
	app, err := bookingsite.New(c, cfg, trust, pool)
	check(t, err)
	site, err := rest.NewServerless(app.Routes)
	check(t, err)
	c.ListenOn = "127.0.0.1:8081"
	resource, err := booking.NewAPI(booking.APIConfig{
		Config:  c,
		Profile: identity.Profile{ClientID: cfg.ClientID, Audience: cfg.Audience},
		Scope:   cfg.Scope,
		Trust:   trust,
		Pool:    pool,
	})
	check(t, err)
	api, err := rest.NewServerless(resource.Routes)
	check(t, err)

	bearer := func(audience string) *http.Request {
		r := httptest.NewRequestWithContext(t.Context(), "GET", operation, nil)
		r.Header.Set("Authorization", "Bearer "+p.Access(t, subject, "device-a", audience))
		return r
	}
	for _, tc := range []struct {
		serve http.HandlerFunc
		path  string
	}{
		{site.Serve, operation},
		{api.Serve, reservations},
	} {
		w := expect(t, tc.serve, httptest.NewRequestWithContext(t.Context(), http.MethodDelete, tc.path, http.NoBody), http.StatusMethodNotAllowed)
		if w.Result().Header.Get("Cache-Control") != "no-store" {
			t.Error("method rejection allowed caching")
		}
	}
	expect(t, site.Serve, get(t, operation, nil), 401)
	expect(t, api.Serve, bearer("booking-api"), 403)
	a := callback(t, site.Serve, p, "device-a")
	b := callback(t, site.Serve, p, "device-b")
	first, second := concurrentLogin(t, site.Serve, pool, a, b)
	id := account(t, site.Serve, first)
	if account(t, site.Serve, second) != id || first.Value == second.Value {
		t.Fatal("concurrent first logins must create separate sessions for one customer")
	}
	var one bool
	check(t, pool.QueryRow(t.Context(), `SELECT count(*) = 1 AND bool_and(account_id = $1 AND issuer = $2 AND subject = $3)
		FROM customers`, id, p.Issuer, subject).Scan(&one))
	if !one {
		t.Fatal("expected exactly one customer matching the verified identity")
	}
	_, err = pool.Exec(t.Context(), `WITH other AS (
		INSERT INTO customers (issuer, subject) VALUES ($1, 'other') RETURNING account_id
	), staff AS (
		INSERT INTO office_staff (customer_id, office, rooms)
		VALUES ($2, 'west', '{R1,R2}') RETURNING customer_id
	) INSERT INTO reservations (customer_id, office, room, request_key)
		SELECT account_id, 'west', 'R3', gen_random_uuid() FROM other UNION ALL
		SELECT customer_id, 'west', unnest('{R1,R2}'::text[]), gen_random_uuid() FROM staff`, p.Issuer, id)
	check(t, err)
	ownReservation(t, expect(t, site.Serve, get(t, operation, first), 200))
	ownReservation(t, expect(t, api.Serve, bearer("booking-api"), 200))
	wrong := expect(t, api.Serve, bearer("invitations-api"), 401)
	if wrong.Header().Get("WWW-Authenticate") != "Bearer" || wrong.Header().Get("Content-Type") != "application/problem+json" {
		t.Fatal("foreign audience did not receive a Bearer challenge and problem response")
	}

	p.Advance(5 * time.Minute)
	ownReservation(t, expect(t, site.Serve, get(t, operation, first), 200))
	if account(t, site.Serve, first) != id || p.Refreshes() != 1 {
		t.Fatal("expected one refresh preserving the customer")
	}
	logout := httptest.NewRequestWithContext(t.Context(), "POST", "/auth/logout", nil)
	logout.Header.Set("Origin", origin)
	logout.AddCookie(first)
	expect(t, site.Serve, logout, 204)
	expect(t, site.Serve, get(t, operation, first), 401)
	again := sessionCookie(t, expect(t, site.Serve, callback(t, site.Serve, p, "device-c"), 303))
	if account(t, site.Serve, again) != id || again.Value == first.Value {
		t.Fatal("a new login must rotate the cookie and preserve the customer")
	}
	ownReservation(t, expect(t, site.Serve, get(t, operation, again), 200))

	expect(t, site.Serve, get(t, "/readyz", nil), 200)
	expect(t, api.Serve, get(t, "/readyz", nil), 200)
	_, err = pool.Exec(t.Context(), "ALTER TABLE reservations RENAME TO reservations_offline")
	check(t, err)
	expect(t, site.Serve, get(t, "/readyz", nil), 503)
	expect(t, api.Serve, get(t, "/readyz", nil), 503)
	_, err = pool.Exec(t.Context(), "ALTER TABLE reservations_offline RENAME TO reservations")
	check(t, err)
	expect(t, site.Serve, get(t, "/readyz", nil), 200)
	expect(t, api.Serve, get(t, "/readyz", nil), 200)

	_, err = pool.Exec(t.Context(), "DELETE FROM reservations; DELETE FROM office_staff; DELETE FROM customers")
	check(t, err)
	expect(t, site.Serve, get(t, "/auth/session", again), 403)
	var remaining int
	check(t, pool.QueryRow(t.Context(), "SELECT count(*) FROM customers").Scan(&remaining))
	if remaining != 0 {
		t.Fatalf("session verification recreated deleted customer (%d rows)", remaining)
	}

	p.Down(true)
	defer p.Down(false)
	p.Advance(2 * time.Hour)
	expect(t, site.Serve, get(t, "/readyz", nil), 200)
	expect(t, api.Serve, get(t, "/readyz", nil), 503)

	schema := pool.Config().ConnConfig.RuntimeParams["search_path"]
	role := schema + "_booking_app"
	_, err = pool.Exec(t.Context(), "CREATE ROLE "+role+
		"; GRANT USAGE ON SCHEMA "+schema+" TO "+role+
		"; GRANT SELECT, INSERT, UPDATE, DELETE ON identity_attempts, identity_sessions TO "+role+
		"; GRANT SELECT, INSERT ON customers TO "+role+
		"; GRANT SELECT ON reservations, office_staff TO "+role)
	check(t, err)
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = pool.Exec(cleanup, "DROP OWNED BY "+role+"; DROP ROLE "+role)
	})
	roleCfg := pool.Config().Copy()
	roleCfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, "SET ROLE "+role)
		return err
	}
	rolePool, err := pgxpool.NewWithConfig(t.Context(), roleCfg)
	check(t, err)
	t.Cleanup(rolePool.Close)
	roleApp, err := bookingsite.New(c, cfg, trust, rolePool)
	check(t, err)
	roleSite, err := rest.NewServerless(roleApp.Routes)
	check(t, err)
	expect(t, roleSite.Serve, get(t, "/readyz", nil), 200)
	for _, revoke := range []struct {
		priv, table string
	}{
		{"INSERT", "customers"},
		{"SELECT", "office_staff"},
		{"DELETE", "identity_sessions"},
		{"UPDATE", "identity_attempts"},
	} {
		_, err = pool.Exec(t.Context(), "REVOKE "+revoke.priv+" ON "+revoke.table+" FROM "+role)
		check(t, err)
		expect(t, roleSite.Serve, get(t, "/readyz", nil), 503)
		_, err = pool.Exec(t.Context(), "GRANT "+revoke.priv+" ON "+revoke.table+" TO "+role)
		check(t, err)
		expect(t, roleSite.Serve, get(t, "/readyz", nil), 200)
	}
}

type expiredUpload struct{}

func (expiredUpload) Read([]byte) (int, error) {
	return 0, os.ErrDeadlineExceeded
}

func TestBookingReadiness(t *testing.T) {
	setupDatabase(t)
	o := newOffice(t)
	probe := func(status int) {
		t.Helper()
		expect(t, o.serve, get(t, "/livez", nil), 200)
		expect(t, o.serve, get(t, "/readyz", nil), status)
	}
	probe(200)
	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, reservations, expiredUpload{})
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Idempotency-Key", `"`+requestKey+`"`)
	r.Header.Set("Authorization", "Bearer "+o.provider.SignAccess(t, map[string]any{
		"sub": "employee", "scope": "booking.read booking.write",
	}))
	if w := expect(t, o.serve, r, 408); w.Result().Header.Get("Cache-Control") != "no-store" {
		t.Error("upload timeout allowed caching")
	}
	for _, grant := range []string{"UPDATE (lock_anchor) ON office_staff", "SELECT ON office_staff", "SELECT ON reservations", "SELECT ON customers"} {
		_, err := o.owner.Exec(t.Context(), "REVOKE "+grant+" FROM "+o.role)
		check(t, err)
		probe(503)
		_, err = o.owner.Exec(t.Context(), "GRANT "+grant+" TO "+o.role)
		check(t, err)
		probe(200)
	}
	location := o.reserve(t)
	_, err := o.owner.Exec(t.Context(), "REVOKE INSERT ON reservations FROM "+o.role)
	check(t, err)
	probe(200)
	if o.reserve(t) != location {
		t.Fatal("failed to replay with INSERT unavailable")
	}
}

func issuer(t *testing.T) (*identitytest.Provider, *identity.Trust) {
	t.Helper()
	p := identitytest.New(t, "booking-web", "booking-api", "booking.read")
	trust, err := identity.NewTrust(identity.Config{
		Issuer: p.Issuer, Roots: p.Roots, Now: p.Now, MaxBytes: 64 << 10,
		RefreshInterval: time.Minute, MaxAge: time.Hour, Timeout: time.Second,
	})
	check(t, err)
	t.Cleanup(trust.Close)
	return p, trust
}

func concurrentLogin(t *testing.T, serve http.HandlerFunc, pool *pgxpool.Pool, a, b *http.Request) (*http.Cookie, *http.Cookie) {
	t.Helper()
	var wg sync.WaitGroup
	defer wg.Wait()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	tx, err := pool.Begin(ctx)
	check(t, err)
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), time.Second)
		defer stop()
		_ = tx.Rollback(cleanup)
	}()
	_, err = tx.Exec(ctx, "LOCK TABLE customers IN SHARE MODE")
	check(t, err)
	first, second := httptest.NewRecorder(), httptest.NewRecorder()
	wg.Go(func() { serve(first, a) })
	wg.Go(func() { serve(second, b) })
	deadline := time.Now().Add(time.Second)
	for {
		var waiting int
		check(t, tx.QueryRow(ctx, `SELECT count(*) FROM pg_locks WHERE relation = 'customers'::regclass
			AND mode = 'RowExclusiveLock' AND NOT granted`).Scan(&waiting))
		if waiting == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected two concurrent customer inserts, saw %d", waiting)
		}
		time.Sleep(5 * time.Millisecond)
	}
	check(t, tx.Commit(ctx))
	wg.Wait()
	return sessionCookie(t, first), sessionCookie(t, second)
}

func callback(t *testing.T, serve http.HandlerFunc, p *identitytest.Provider, sid string) *http.Request {
	t.Helper()
	login := expect(t, serve, get(t, "/auth/login", nil), 302)
	r := get(t, p.Authorize(t, login.Header().Get("Location"), subject, sid), nil)
	for _, cookie := range login.Result().Cookies() {
		r.AddCookie(cookie)
	}
	return r
}

func sessionCookie(t *testing.T, callback *httptest.ResponseRecorder) *http.Cookie {
	t.Helper()
	if callback.Code != 303 || callback.Header().Get("Location") != "/" {
		t.Fatalf("callback returned %d, want 303 to /", callback.Code)
	}
	for _, cookie := range callback.Result().Cookies() {
		if cookie.Name == identity.SessionCookie && cookie.Value != "" {
			return cookie
		}
	}
	t.Fatal("no session cookie")
	return nil
}

func account(t *testing.T, serve http.HandlerFunc, cookie *http.Cookie) uuid.UUID {
	t.Helper()
	w := expect(t, serve, get(t, "/auth/session", cookie), 200)
	var session struct {
		AccountID uuid.UUID `json:"accountId"`
	}
	check(t, json.Unmarshal(w.Body.Bytes(), &session))
	if session.AccountID == uuid.Nil() {
		t.Fatal("no customer ID in session")
	}
	return session.AccountID
}

func ownReservation(t *testing.T, w *httptest.ResponseRecorder) {
	t.Helper()
	var result struct {
		Count int `json:"count"`
	}
	check(t, json.Unmarshal(w.Body.Bytes(), &result))
	if result.Count != 2 {
		t.Fatalf("expected only this customer's two reservations, got %d", result.Count)
	}
}

func get(t *testing.T, path string, cookie *http.Cookie) *http.Request {
	t.Helper()
	r := httptest.NewRequestWithContext(t.Context(), "GET", path, nil)
	if cookie != nil {
		r.AddCookie(cookie)
	}
	return r
}

func expect(t *testing.T, serve http.HandlerFunc, r *http.Request, status int) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	serve(w, r)
	if w.Code != status {
		t.Fatalf("%s %s returned %d, want %d", r.Method, r.URL.Path, w.Code, status)
	}
	return w
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
