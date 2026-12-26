//go:build integration

package booking_test

import (
	"context"
	"crypto/rand"
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	bookingsite "example.com/backend/examples/booking/site"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/tests/fixtures/oidc"
)

const (
	origin    = "https://booking.example.test"
	subject   = "new-customer"
	operation = "/v1/reservations/count"
)

type bookingSiteEnv struct {
	pool      *pgxpool.Pool
	provider  *identitytest.Provider
	trust     *identity.Trust
	browser   browser.Config
	serverCfg local.Config
	site      http.HandlerFunc
	api       http.HandlerFunc
}

type seededBookingRows struct {
	ownID        string
	managedID    string
	hiddenWestID string
	hiddenEastID string
}

func newBookingSiteEnv(t *testing.T, dsn string) *bookingSiteEnv {
	t.Helper()
	pool := identitytest.Pool(t, dsn)
	const sqlDir = "internal/platform/identity/browser/"
	identitytest.Apply(t, pool, sqlDir+"schema.sql", "examples/booking/schema/migrations/00001_booking.sql")
	p, trust := issuer(t)
	key := make([]byte, 32)
	_, err := rand.Read(key)
	check(t, err)
	cfg := browser.Config{
		Origin: origin, ClientID: "booking-web", Audience: "booking-api", Scope: "booking.read",
		ClientSecret: identitytest.Secret, Now: p.Now, CookieKey: key,
		IdleTTL: 15 * time.Minute, AbsoluteTTL: time.Hour, AttemptTTL: time.Minute,
		TokenTimeout: time.Second,
	}
	c := local.Config{
		Profile: "local", ListenOn: "127.0.0.1:8080", MaxConcurrent: 8,
		TimeoutMillis: 2000, MaxBytes: 4096,
	}
	site, err := bookingsite.New(c, cfg, trust, pool)
	check(t, err)
	api, err := newProtectedAPI(t, pool, trust, nil)
	check(t, err)
	return &bookingSiteEnv{
		pool:      pool,
		provider:  p,
		trust:     trust,
		browser:   cfg,
		serverCfg: c,
		site:      site.ServeHTTP,
		api:       api.ServeHTTP,
	}
}

func (e *bookingSiteEnv) bearer(t *testing.T, audience string) *http.Request {
	t.Helper()
	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, operation, http.NoBody)
	r.Header.Set("Authorization", "Bearer "+e.provider.Access(t, subject, "device-a", audience))
	return r
}

func (*bookingSiteEnv) postSite(t *testing.T, cookie *http.Cookie) *http.Request {
	t.Helper()
	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, reservations, strings.NewReader(`{"room":"R5"}`))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Idempotency-Key", `"`+uuid.New().String()+`"`)
	if cookie != nil {
		r.AddCookie(cookie)
		r.Header.Set("Origin", origin)
		r.Header.Set("Sec-Fetch-Site", "same-origin")
	}
	return r
}

func (e *bookingSiteEnv) seedStaffAndReservations(t *testing.T, customerID uuid.UUID) seededBookingRows {
	t.Helper()
	var rows seededBookingRows
	check(t, e.pool.QueryRow(t.Context(), `WITH other AS (
		INSERT INTO customers (issuer, subject) VALUES ($1, 'other') RETURNING account_id
	), east AS (
		INSERT INTO customers (issuer, subject) VALUES ($1, 'peer-east') RETURNING account_id
	), staff AS (
		INSERT INTO office_staff (customer_id, office, rooms, manages)
		VALUES ($2, 'west', '{R1,R2}', '{R3}') RETURNING customer_id
	), r_own1 AS (
		INSERT INTO reservations (customer_id, office, room, request_key)
		SELECT customer_id, 'west', 'R1', gen_random_uuid() FROM staff RETURNING reservation_id
	), r_own2 AS (
		INSERT INTO reservations (customer_id, office, room, request_key)
		SELECT customer_id, 'west', 'R2', gen_random_uuid() FROM staff RETURNING reservation_id
	), r_managed AS (
		INSERT INTO reservations (customer_id, office, room, request_key)
		SELECT account_id, 'west', 'R3', gen_random_uuid() FROM other RETURNING reservation_id
	), r_hidden_west AS (
		INSERT INTO reservations (customer_id, office, room, request_key)
		SELECT account_id, 'west', 'R4', gen_random_uuid() FROM other RETURNING reservation_id
	), r_hidden_east AS (
		INSERT INTO reservations (customer_id, office, room, request_key)
		SELECT account_id, 'east', 'R1', gen_random_uuid() FROM east RETURNING reservation_id
	) SELECT
		(SELECT reservation_id::text FROM r_own1),
		(SELECT reservation_id::text FROM r_managed),
		(SELECT reservation_id::text FROM r_hidden_west),
		(SELECT reservation_id::text FROM r_hidden_east)`, e.provider.Issuer, customerID).
		Scan(&rows.ownID, &rows.managedID, &rows.hiddenWestID, &rows.hiddenEastID))
	return rows
}

func TestBooking(t *testing.T) {
	dsn := setupDatabase(t)

	t.Run("MethodAndAuthBoundaries", func(t *testing.T) {
		e := newBookingSiteEnv(t, dsn)
		missingProfile, public := e.serverCfg, e.serverCfg
		missingProfile.Profile = ""
		public.ListenOn = "0.0.0.0:8080"
		for _, cfg := range []local.Config{missingProfile, public} {
			if site, err := bookingsite.New(cfg, e.browser, e.trust, e.pool); err == nil || site != nil {
				t.Errorf("accepted invalid local site configuration %+v", cfg)
			}
		}
		assertProblem(t, serveRec(e.site, httptest.NewRequestWithContext(t.Context(), http.MethodDelete, operation, http.NoBody)), http.StatusUnauthorized, "unauthorized", "")
		assertProblem(t, serveRec(e.site, httptest.NewRequestWithContext(t.Context(), http.MethodDelete, reservations, http.NoBody)), http.StatusUnauthorized, "unauthorized", "")
		assertProblem(t, serveRec(e.site, e.postSite(t, nil)), http.StatusUnauthorized, "unauthorized", "")
		if w := expect(t, e.api, httptest.NewRequestWithContext(t.Context(), http.MethodDelete, reservations, http.NoBody), http.StatusUnauthorized); w.Result().Header.Get("Cache-Control") != "no-store" {
			t.Error("method rejection allowed caching")
		}
		assertProblem(t, serveRec(e.site, get(t, operation, nil)), http.StatusUnauthorized, "unauthorized", "")
		expect(t, e.api, e.bearer(t, "booking-api"), http.StatusForbidden)
		wrong := expect(t, e.api, e.bearer(t, "invitations-api"), http.StatusUnauthorized)
		if wrong.Header().Get("WWW-Authenticate") != "Bearer" || wrong.Header().Get("Content-Type") != "application/problem+json" {
			t.Fatal("foreign audience did not receive a Bearer challenge and problem response")
		}
	})

	t.Run("ConcurrentLoginAndStaffVisibility", func(t *testing.T) {
		e := newBookingSiteEnv(t, dsn)
		a := callback(t, e.site, e.provider, "device-a")
		b := callback(t, e.site, e.provider, "device-b")
		loginA, loginB := concurrentInserts(t, e.site, e.pool, "customers", a, b)
		first, second := sessionCookie(t, loginA), sessionCookie(t, loginB)
		id := account(t, e.site, first)
		if account(t, e.site, second) != id || first.Value == second.Value {
			t.Fatal("concurrent first logins must create separate sessions for one customer")
		}
		var one bool
		check(t, e.pool.QueryRow(t.Context(), `SELECT count(*) = 1 AND bool_and(account_id = $1 AND issuer = $2 AND subject = $3)
			FROM customers`, id, e.provider.Issuer, subject).Scan(&one))
		if !one {
			t.Fatal("expected exactly one customer matching the verified identity")
		}
		assertProblem(t, serveRec(e.site, get(t, operation, first)), http.StatusForbidden, "forbidden", "")

		rows := e.seedStaffAndReservations(t, id)
		ownReservation(t, expect(t, e.site, get(t, operation, first), http.StatusOK))
		ownReservation(t, expect(t, e.api, e.bearer(t, "booking-api"), http.StatusOK))
		for _, tc := range []struct {
			id, room string
		}{
			{rows.ownID, "R1"},
			{rows.managedID, "R3"},
		} {
			rec := expect(t, e.site, get(t, reservations+"/"+tc.id, first), http.StatusOK)
			var got struct {
				ID   string `json:"id"`
				Room string `json:"room"`
			}
			check(t, json.Unmarshal(rec.Body.Bytes(), &got))
			if got.ID != tc.id || got.Room != tc.room || rec.Header().Get("Cache-Control") != "no-store" {
				t.Fatalf("GET %s got %+v headers=%v", tc.id, got, rec.Header())
			}
		}
		for _, hidden := range []string{rows.hiddenWestID, rows.hiddenEastID, uuid.New().String()} {
			rec := serveRec(e.site, get(t, reservations+"/"+hidden, first))
			assertProblem(t, rec, http.StatusNotFound, "not_found", "")
			if strings.Contains(rec.Body.String(), hidden) {
				t.Fatalf("404 leaked reservation ID %s", hidden)
			}
		}
		assertProblem(t, serveRec(e.site, get(t, operation+"?office=east", first)), http.StatusBadRequest, "invalid_request", "")
		badKey := get(t, operation, first)
		badKey.Header.Set("Idempotency-Key", `"`+uuid.New().String()+`"`)
		assertProblem(t, serveRec(e.site, badKey), http.StatusBadRequest, "invalid_request", "")
		assertProblem(t, serveRec(e.site, e.postSite(t, first)), http.StatusNotFound, "not_found", "")
		var totalRows int
		check(t, e.pool.QueryRow(t.Context(), "SELECT count(*) FROM reservations").Scan(&totalRows))
		if totalRows != 5 {
			t.Fatalf("browser POST mutated reservations: got %d rows, want 5", totalRows)
		}
		delByID := httptest.NewRequestWithContext(t.Context(), http.MethodDelete, reservations+"/"+rows.ownID, http.NoBody)
		delByID.AddCookie(first)
		assertProblem(t, serveRec(e.site, delByID), http.StatusForbidden, "forbidden", "")
		delByID.Header.Set("Origin", origin)
		delByID.Header.Set("Sec-Fetch-Site", "same-origin")
		assertProblem(t, serveRec(e.site, delByID), http.StatusMethodNotAllowed, "method_not_allowed", "GET, HEAD")

		_, err := e.pool.Exec(t.Context(), "UPDATE office_staff SET rooms = '{}', manages = '{}' WHERE customer_id = $1", id)
		check(t, err)
		for _, revoked := range []string{rows.ownID, rows.managedID} {
			assertProblem(t, serveRec(e.site, get(t, reservations+"/"+revoked, first)), http.StatusNotFound, "not_found", "")
		}
		if rec := expect(t, e.site, get(t, operation, first), http.StatusOK); rec.Body.String() != `{"count":0}` {
			t.Fatalf("count after room revocation = %q, want 0", rec.Body.String())
		}
		_, err = e.pool.Exec(t.Context(), "DELETE FROM office_staff WHERE customer_id = $1", id)
		check(t, err)
		assertProblem(t, serveRec(e.site, get(t, operation, first)), http.StatusForbidden, "forbidden", "")

		_, err = e.pool.Exec(t.Context(), "DELETE FROM reservations; DELETE FROM customers")
		check(t, err)
		expect(t, e.site, get(t, "/auth/session", first), http.StatusForbidden)
		var remaining int
		check(t, e.pool.QueryRow(t.Context(), "SELECT count(*) FROM customers").Scan(&remaining))
		if remaining != 0 {
			t.Fatalf("session verification recreated deleted customer (%d rows)", remaining)
		}
	})

	t.Run("SessionSurvivalLogoutAndRelogin", func(t *testing.T) {
		e := newBookingSiteEnv(t, dsn)
		first := sessionCookie(t, expect(t, e.site, callback(t, e.site, e.provider, "device-a"), http.StatusSeeOther))
		id := account(t, e.site, first)
		e.seedStaffAndReservations(t, id)

		e.provider.Down(true)
		e.provider.Advance(5 * time.Minute)
		ownReservation(t, expect(t, e.site, get(t, operation, first), http.StatusOK))
		if account(t, e.site, first) != id {
			t.Fatal("expected active session to survive IdP outage without refreshing")
		}
		e.provider.Down(false)
		logout := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/auth/logout", http.NoBody)
		logout.Header.Set("Origin", origin)
		logout.AddCookie(first)
		expect(t, e.site, logout, http.StatusNoContent)
		expect(t, e.site, get(t, operation, first), http.StatusUnauthorized)
		again := sessionCookie(t, expect(t, e.site, callback(t, e.site, e.provider, "device-c"), http.StatusSeeOther))
		if account(t, e.site, again) != id || again.Value == first.Value {
			t.Fatal("a new login must rotate the cookie and preserve the customer")
		}
		ownReservation(t, expect(t, e.site, get(t, operation, again), http.StatusOK))
	})

	t.Run("ReadinessAndIssuerOutage", func(t *testing.T) {
		e := newBookingSiteEnv(t, dsn)
		expect(t, e.site, get(t, "/readyz", nil), http.StatusOK)
		expect(t, e.api, get(t, "/readyz", nil), http.StatusOK)
		_, err := e.pool.Exec(t.Context(), "ALTER TABLE reservations RENAME TO reservations_offline")
		check(t, err)
		t.Cleanup(func() {
			cleanCtx, cancel := cleanupContext(t)
			defer cancel()
			if _, err := e.pool.Exec(cleanCtx, "ALTER TABLE IF EXISTS reservations_offline RENAME TO reservations"); err != nil {
				t.Errorf("restore test database: %v", err)
			}
		})
		expect(t, e.site, get(t, "/readyz", nil), http.StatusServiceUnavailable)
		expect(t, e.api, get(t, "/readyz", nil), http.StatusServiceUnavailable)
		_, err = e.pool.Exec(t.Context(), "ALTER TABLE reservations_offline RENAME TO reservations")
		check(t, err)
		expect(t, e.site, get(t, "/readyz", nil), http.StatusOK)
		expect(t, e.api, get(t, "/readyz", nil), http.StatusOK)

		e.provider.Down(true)
		t.Cleanup(func() { e.provider.Down(false) })
		e.provider.Advance(2 * time.Hour)
		expect(t, e.site, get(t, "/readyz", nil), http.StatusOK)
		expect(t, e.api, get(t, "/readyz", nil), http.StatusServiceUnavailable)
	})

	t.Run("RolePrivileges", func(t *testing.T) {
		e := newBookingSiteEnv(t, dsn)
		schema := e.pool.Config().ConnConfig.RuntimeParams["search_path"]
		role := schema + "_booking_app"
		_, err := e.pool.Exec(t.Context(), "CREATE ROLE "+role+
			"; GRANT USAGE ON SCHEMA "+schema+" TO "+role+
			"; GRANT SELECT, INSERT, UPDATE, DELETE ON identity_sessions TO "+role+
			"; GRANT SELECT, INSERT ON customers TO "+role+
			"; GRANT SELECT ON reservations, office_staff TO "+role)
		check(t, err)
		t.Cleanup(func() {
			cleanCtx, cancel := cleanupContext(t)
			defer cancel()
			if _, err := e.pool.Exec(cleanCtx, "DROP OWNED BY "+role+"; DROP ROLE "+role); err != nil {
				t.Errorf("restore test database: %v", err)
			}
		})
		roleCfg := e.pool.Config().Copy()
		roleCfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
			_, err := conn.Exec(ctx, "SET ROLE "+role)
			return err
		}
		rolePool, err := pgxpool.NewWithConfig(t.Context(), roleCfg)
		check(t, err)
		t.Cleanup(rolePool.Close)
		roleSite, err := bookingsite.New(e.serverCfg, e.browser, e.trust, rolePool)
		check(t, err)
		expect(t, roleSite.ServeHTTP, get(t, "/readyz", nil), http.StatusOK)
		for _, revoke := range []struct {
			priv, table string
		}{
			{"INSERT", "customers"},
			{"SELECT", "office_staff"},
			{"DELETE", "identity_sessions"},
		} {
			_, err = e.pool.Exec(t.Context(), "REVOKE "+revoke.priv+" ON "+revoke.table+" FROM "+role)
			check(t, err)
			expect(t, roleSite.ServeHTTP, get(t, "/readyz", nil), http.StatusServiceUnavailable)
			_, err = e.pool.Exec(t.Context(), "GRANT "+revoke.priv+" ON "+revoke.table+" TO "+role)
			check(t, err)
			expect(t, roleSite.ServeHTTP, get(t, "/readyz", nil), http.StatusOK)
		}
	})
}

func TestBookingReadiness(t *testing.T) {
	dsn := setupDatabase(t)
	o := newOffice(t, dsn)
	probe := func(status int) {
		t.Helper()
		expect(t, o.serve, get(t, "/livez", nil), http.StatusOK)
		expect(t, o.serve, get(t, "/readyz", nil), status)
	}
	probe(http.StatusOK)
	for _, grant := range []string{"UPDATE (lock_anchor) ON office_staff", "SELECT ON office_staff", "SELECT ON reservations", "SELECT ON customers"} {
		_, err := o.owner.Exec(t.Context(), "REVOKE "+grant+" FROM "+o.role)
		check(t, err)
		probe(http.StatusServiceUnavailable)
		_, err = o.owner.Exec(t.Context(), "GRANT "+grant+" TO "+o.role)
		check(t, err)
		probe(http.StatusOK)
	}
	location := o.reserve(t)
	_, err := o.owner.Exec(t.Context(), "REVOKE INSERT ON reservations FROM "+o.role)
	check(t, err)
	probe(http.StatusServiceUnavailable)
	if o.reserve(t) != location {
		t.Fatal("failed to replay with INSERT unavailable")
	}
	_, err = o.owner.Exec(t.Context(), "GRANT INSERT ON reservations TO "+o.role)
	check(t, err)
	probe(http.StatusOK)
	o.book(t, "employee", "R2", uuid.New().String(), http.StatusCreated)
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

func concurrentInserts(t *testing.T, serve http.HandlerFunc, pool *pgxpool.Pool, table string, a, b *http.Request) (*httptest.ResponseRecorder, *httptest.ResponseRecorder) {
	t.Helper()
	var wg sync.WaitGroup
	defer wg.Wait()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	tx, err := pool.Begin(ctx)
	check(t, err)
	defer func() { _ = postgres.Rollback(ctx, tx) }()
	_, err = tx.Exec(ctx, "LOCK TABLE "+pgx.Identifier{table}.Sanitize()+" IN SHARE MODE")
	check(t, err)
	first, second := httptest.NewRecorder(), httptest.NewRecorder()
	wg.Go(func() { serve(first, a) })
	wg.Go(func() { serve(second, b) })
	waitCtx, stopWait := context.WithTimeout(ctx, time.Second)
	defer stopWait()
	pending := errors.New("waiting for concurrent inserts")
	if waiting, err := backoff.Retry(waitCtx, func() (int, error) {
		var waiting int
		if err := tx.QueryRow(waitCtx, `SELECT count(*) FROM pg_locks WHERE relation = $1::text::regclass
			AND mode = 'RowExclusiveLock' AND NOT granted`, table).Scan(&waiting); err != nil {
			return waiting, backoff.Permanent(err)
		}
		if waiting == 2 {
			return waiting, nil
		}
		return waiting, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(5*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
		if errors.Is(err, backoff.ErrPermanent) {
			t.Fatal(err)
		}
		t.Fatalf("expected two concurrent inserts into %s, saw %d", table, waiting)
	}
	check(t, tx.Commit(ctx))
	wg.Wait()
	return first, second
}

func callback(t *testing.T, serve http.HandlerFunc, p *identitytest.Provider, sid string) *http.Request {
	t.Helper()
	login := expect(t, serve, get(t, "/auth/login", nil), http.StatusFound)
	r := get(t, p.Authorize(t, login.Header().Get("Location"), subject, sid), nil)
	for _, cookie := range login.Result().Cookies() {
		r.AddCookie(cookie)
	}
	return r
}

func sessionCookie(t *testing.T, callback *httptest.ResponseRecorder) *http.Cookie {
	t.Helper()
	if callback.Code != http.StatusSeeOther || callback.Header().Get("Location") != "/" {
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
	w := expect(t, serve, get(t, "/auth/session", cookie), http.StatusOK)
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
	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, http.NoBody)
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

func serveRec(serve http.HandlerFunc, r *http.Request) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	serve(w, r)
	return w
}

func assertProblem(t *testing.T, w *httptest.ResponseRecorder, status int, code, allow string) {
	t.Helper()
	if w.Code != status ||
		w.Header().Get("Content-Type") != "application/problem+json" ||
		w.Header().Get("Cache-Control") != "no-store" ||
		w.Header().Get("Location") != "" ||
		w.Header().Get("Allow") != allow {
		t.Fatalf("got status=%d headers=%v body=%q, want %d %s allow=%q", w.Code, w.Header(), w.Body.String(), status, code, allow)
	}
	var body struct {
		Status int    `json:"status"`
		Code   string `json:"code"`
	}
	check(t, json.Unmarshal(w.Body.Bytes(), &body))
	if body.Status != status || body.Code != code {
		t.Fatalf("problem=%+v, want %d %s", body, status, code)
	}
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
