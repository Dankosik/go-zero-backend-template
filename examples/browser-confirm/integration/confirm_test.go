//go:build integration

package browserconfirm_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/rest"

	"example.com/backend/examples/browser-confirm"
	"example.com/backend/examples/browser-confirm/internal/handler"
	"example.com/backend/examples/browser-confirm/internal/svc"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/fixtures/oidc"
	"example.com/backend/tests/fixtures/pgtest"
)

const (
	auth      = "internal/platform/identity/browser/"
	schemaSQL = "examples/browser-confirm/migrations/00001_browser_confirm.sql"
)

func TestAppRoleCanConfirmButCannotRegisterEmployees(t *testing.T) {
	t.Setenv("P15_DATABASE_URL", pgtest.Start(t).AdminDSN("postgres"))
	pool := identitytest.Pool(t)
	identitytest.Apply(t, pool, auth+"attempts.sql", auth+"schema.sql", schemaSQL)
	grants := identitytest.ReadSQL(t, "examples/browser-confirm/grants.sql")
	ctx := t.Context()
	schema := pool.Config().ConnConfig.RuntimeParams["search_path"]
	role := schema + "_app"
	_, err := pool.Exec(ctx, "CREATE ROLE "+role+"; GRANT USAGE ON SCHEMA "+schema+" TO "+role+";"+
		strings.ReplaceAll(grants, `:"app_role"`, role)+
		"INSERT INTO employees VALUES (gen_random_uuid(), 'issuer', 'employee');")
	if err != nil {
		t.Fatal(err)
	}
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
	rolePool, err := pgxpool.NewWithConfig(ctx, roleCfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rolePool.Close)
	if !svc.Ready(ctx, rolePool) {
		t.Fatal("ready returned false under least-privilege app role")
	}
	tag, err := rolePool.Exec(ctx, `INSERT INTO confirmations(account_id, value)
		SELECT account_id, 5 FROM employees WHERE issuer = 'issuer' AND subject = 'employee'`)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("app did not confirm the linked employee: %v", err)
	}
	_, err = rolePool.Exec(ctx, "INSERT INTO employees VALUES (gen_random_uuid(), 'issuer', 'new-customer')")
	if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != pgerrcode.InsufficientPrivilege {
		t.Fatalf("expected insufficient privilege for employee registration, got %v", err)
	}
	for _, revoke := range []struct {
		priv, table string
	}{
		{"SELECT", "employees"},
		{"INSERT", "confirmations"},
		{"DELETE", "identity_sessions"},
		{"UPDATE", "identity_attempts"},
	} {
		if _, err := pool.Exec(ctx, "REVOKE "+revoke.priv+" ON "+revoke.table+" FROM "+role); err != nil {
			t.Fatal(err)
		}
		if svc.Ready(ctx, rolePool) {
			t.Fatalf("ready returned true after revoking %s on %s", revoke.priv, revoke.table)
		}
		if _, err := pool.Exec(ctx, "GRANT "+revoke.priv+" ON "+revoke.table+" TO "+role); err != nil {
			t.Fatal(err)
		}
		if !svc.Ready(ctx, rolePool) {
			t.Fatalf("ready returned false after restoring %s on %s", revoke.priv, revoke.table)
		}
	}
}

func TestEmployeeMatchRequiresExactPair(t *testing.T) {
	t.Setenv("P15_DATABASE_URL", pgtest.Start(t).AdminDSN("postgres"))
	pool := identitytest.Pool(t)
	identitytest.Apply(t, pool, schemaSQL)
	ctx := t.Context()
	const issuer = "https://id.example/realms/invitations"
	id := uuid.New()
	if _, err := pool.Exec(ctx, "INSERT INTO employees(account_id, issuer, subject) VALUES ($1, $2, 'Employee')", id, issuer); err != nil {
		t.Fatal(err)
	}
	resolve := svc.Employees(pool)
	for _, login := range []bool{true, false} {
		for _, pair := range [][2]string{{issuer + "/other", "Employee"}, {issuer, "employee"}, {issuer, "new-customer"}} {
			if got, err := resolve(ctx, browser.AccountQuery{Issuer: pair[0], Subject: pair[1], Provision: login}); !errors.Is(err, browser.ErrForbidden) || got != uuid.Nil() {
				t.Fatalf("unlinked pair %q on login=%v returned %s, %v", pair, login, got, err)
			}
		}
		if got, err := resolve(ctx, browser.AccountQuery{Issuer: issuer, Subject: "Employee", Provision: login}); err != nil || got != id {
			t.Fatalf("linked pair on login=%v returned %s, %v", login, got, err)
		}
	}
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM employees").Scan(&count); err != nil || count != 1 {
		t.Fatalf("employee count %d, %v", count, err)
	}
	if _, err := pool.Exec(ctx, "ALTER TABLE employees RENAME TO unavailable"); err != nil {
		t.Fatal(err)
	}
	if got, err := resolve(ctx, browser.AccountQuery{Issuer: issuer, Subject: "Employee", Provision: true}); err == nil || errors.Is(err, browser.ErrForbidden) || got != uuid.Nil() {
		t.Fatalf("missing table was not reported as a storage error, got %s, %v", got, err)
	}
}

func TestInvitationsReadyAndConfirmBoundaries(t *testing.T) {
	t.Setenv("P15_DATABASE_URL", pgtest.Start(t).AdminDSN("postgres"))
	const (
		origin = "https://app.example.com"
		scope  = "invitations.write"
	)
	setupServer := func(t *testing.T, accounts browser.Accounts, handlerTracer pgx.QueryTracer) (http.Handler, *identitytest.Provider, *pgxpool.Pool) {
		t.Helper()
		pool := identitytest.Pool(t)
		identitytest.Apply(t, pool, auth+"attempts.sql", auth+"schema.sql", schemaSQL)
		idp := identitytest.New(t, "invitations-web", "invitations-api", scope)
		trust, err := identity.NewTrust(identity.Config{
			Issuer: idp.Issuer, Roots: idp.Roots, MaxAge: time.Minute,
			RefreshInterval: time.Second, Timeout: time.Second, MaxBytes: 65536, Now: idp.Now,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(trust.Close)
		cfg := browser.Config{
			Origin: origin, ClientID: "invitations-web", Audience: "invitations-api",
			Scope: scope, ClientSecret: identitytest.Secret, Now: idp.Now,
			Keys: map[string][]byte{"v1": bytes.Repeat([]byte{1}, 32)}, ActiveKey: "v1",
			AttemptTTL: time.Minute, IdleTTL: 15 * time.Minute, AbsoluteTTL: time.Hour,
			RefreshTimeout: time.Second, RefreshBefore: 10 * time.Second,
		}
		c := local.Config{Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 2000, MaxBytes: 65536, MaxConcurrent: 8}
		var server *web.Server
		if accounts == nil && handlerTracer == nil {
			server, err = browserconfirm.New(c, cfg, trust, pool)
			if err != nil {
				t.Fatal(err)
			}
		} else {
			if accounts == nil {
				accounts = svc.Employees(pool)
			}
			authSrv, err := browser.New(cfg, trust, pool, accounts)
			if err != nil {
				t.Fatal(err)
			}
			server, err = web.New("browser-confirm", c, func(ctx context.Context) bool {
				return svc.Ready(ctx, pool)
			})
			if err != nil {
				t.Fatal(err)
			}
			authSrv.Register(server.Routes)
			handlerPool := pool
			if handlerTracer != nil {
				hCfg := pool.Config().Copy()
				hCfg.ConnConfig.Tracer = handlerTracer
				handlerPool, err = pgxpool.NewWithConfig(t.Context(), hCfg)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(handlerPool.Close)
			}
			handler.RegisterHandlers(server.Routes, &svc.ServiceContext{Pool: handlerPool, MaxBytes: c.MaxBytes})
		}
		router, err := rest.NewServerless(server.Routes)
		if err != nil {
			t.Fatal(err)
		}
		return http.HandlerFunc(router.Serve), idp, pool
	}
	login := func(t *testing.T, api http.Handler, idp *identitytest.Provider) (*http.Cookie, string) {
		t.Helper()
		w := httptest.NewRecorder()
		api.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, origin+"/auth/login", http.NoBody))
		if w.Code != http.StatusFound {
			t.Fatalf("login returned %d", w.Code)
		}
		cb := idp.Authorize(t, w.Header().Get("Location"), "employee", "sid-1")
		cbReq := httptest.NewRequestWithContext(t.Context(), http.MethodGet, cb, http.NoBody)
		for _, c := range w.Result().Cookies() {
			cbReq.AddCookie(c)
		}
		w = httptest.NewRecorder()
		api.ServeHTTP(w, cbReq)
		if w.Code != http.StatusSeeOther {
			t.Fatalf("callback returned %d", w.Code)
		}
		var sess *http.Cookie
		for _, c := range w.Result().Cookies() {
			if c.Name == identity.SessionCookie && c.Value != "" {
				sess = c
			}
		}
		if sess == nil {
			t.Fatal("missing session cookie")
		}
		sReq := httptest.NewRequestWithContext(t.Context(), http.MethodGet, origin+"/auth/session", http.NoBody)
		sReq.AddCookie(sess)
		w = httptest.NewRecorder()
		api.ServeHTTP(w, sReq)
		if w.Code != http.StatusOK {
			t.Fatalf("session returned %d", w.Code)
		}
		var view struct {
			CSRF string `json:"csrfToken"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &view); err != nil || view.CSRF == "" {
			t.Fatalf("invalid session body %q (%v)", w.Body.String(), err)
		}
		return sess, view.CSRF
	}

	t.Run("readiness", func(t *testing.T) {
		api, _, pool := setupServer(t, nil, nil)
		w := httptest.NewRecorder()
		api.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, origin+"/readyz", http.NoBody))
		if w.Code != http.StatusOK || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("readyz returned %d cache-control=%q, want 200 no-store", w.Code, w.Header().Get("Cache-Control"))
		}
		if _, err := pool.Exec(t.Context(), "ALTER TABLE confirmations RENAME TO confirmations_offline"); err != nil {
			t.Fatal(err)
		}
		w = httptest.NewRecorder()
		api.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, origin+"/readyz", http.NoBody))
		if w.Code != http.StatusServiceUnavailable || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("readyz without confirmations returned %d cache-control=%q, want 503 no-store", w.Code, w.Header().Get("Cache-Control"))
		}
		if _, err := pool.Exec(t.Context(), "ALTER TABLE confirmations_offline RENAME TO confirmations"); err != nil {
			t.Fatal(err)
		}
		w = httptest.NewRecorder()
		api.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, origin+"/readyz", http.NoBody))
		if w.Code != http.StatusOK || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("readyz after restore returned %d cache-control=%q, want 200 no-store", w.Code, w.Header().Get("Cache-Control"))
		}
		w = httptest.NewRecorder()
		unauth := httptest.NewRequestWithContext(t.Context(), http.MethodPost, origin+"/v1/confirm", strings.NewReader(`{"value":5}`))
		unauth.Header.Set("Content-Type", "application/json")
		api.ServeHTTP(w, unauth)
		if w.Code != http.StatusUnauthorized || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("unauthenticated confirm returned %d cache-control=%q, want 401 no-store", w.Code, w.Header().Get("Cache-Control"))
		}
	})

	t.Run("db-error-unavailable", func(t *testing.T) {
		api, idp, pool := setupServer(t, nil, nil)
		if _, err := pool.Exec(t.Context(), "INSERT INTO employees(account_id, issuer, subject) VALUES ($1, $2, 'employee')", uuid.New(), idp.Issuer); err != nil {
			t.Fatal(err)
		}
		sess, csrf := login(t, api, idp)
		if _, err := pool.Exec(t.Context(), "ALTER TABLE confirmations RENAME TO confirmations_offline"); err != nil {
			t.Fatal(err)
		}
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, origin+"/v1/confirm", strings.NewReader(`{"value":5}`))
		r.Header.Set("Origin", origin)
		r.Header.Set("Sec-Fetch-Site", "same-origin")
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("X-Csrf-Token", csrf)
		r.AddCookie(sess)
		w := httptest.NewRecorder()
		api.ServeHTTP(w, r)
		var problem struct {
			Status int    `json:"status"`
			Code   string `json:"code"`
		}
		if w.Code != http.StatusServiceUnavailable || w.Header().Get("Cache-Control") != "no-store" ||
			json.Unmarshal(w.Body.Bytes(), &problem) != nil ||
			problem.Status != http.StatusServiceUnavailable || problem.Code != "dependency_unavailable" {
			t.Fatalf("non-FK DB error returned status=%d cache-control=%q body=%q, want 503 dependency_unavailable no-store",
				w.Code, w.Header().Get("Cache-Control"), w.Body.String())
		}
	})

	t.Run("deleted-employee-fk", func(t *testing.T) {
		ghostID := uuid.New()
		api, idp, _ := setupServer(t, func(context.Context, browser.AccountQuery) (uuid.UUID, error) {
			return ghostID, nil
		}, nil)
		sess, csrf := login(t, api, idp)
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, origin+"/v1/confirm", strings.NewReader(`{"value":5}`))
		r.Header.Set("Origin", origin)
		r.Header.Set("Sec-Fetch-Site", "same-origin")
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("X-Csrf-Token", csrf)
		r.AddCookie(sess)
		w := httptest.NewRecorder()
		api.ServeHTTP(w, r)
		var problem struct {
			Status int    `json:"status"`
			Code   string `json:"code"`
		}
		if w.Code != http.StatusForbidden ||
			json.Unmarshal(w.Body.Bytes(), &problem) != nil ||
			problem.Status != http.StatusForbidden || problem.Code != "forbidden" {
			t.Fatalf("FK 23503 returned status=%d body=%q, want 403 forbidden", w.Code, w.Body.String())
		}
	})

	t.Run("canceled-context", func(t *testing.T) {
		tracer := &cancelOnInsert{}
		api, idp, pool := setupServer(t, nil, tracer)
		if _, err := pool.Exec(t.Context(), "INSERT INTO employees(account_id, issuer, subject) VALUES ($1, $2, 'employee')", uuid.New(), idp.Issuer); err != nil {
			t.Fatal(err)
		}
		sess, csrf := login(t, api, idp)
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		tracer.cancel = stop
		r := httptest.NewRequestWithContext(ctx, http.MethodPost, origin+"/v1/confirm", strings.NewReader(`{"value":5}`))
		r.Header.Set("Origin", origin)
		r.Header.Set("Sec-Fetch-Site", "same-origin")
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("X-Csrf-Token", csrf)
		r.AddCookie(sess)
		w := httptest.NewRecorder()
		api.ServeHTTP(w, r)
		if !tracer.triggered {
			t.Fatal("ConfirmHandler never reached INSERT INTO confirmations")
		}
		var problem struct {
			Status int    `json:"status"`
			Code   string `json:"code"`
		}
		if w.Code != http.StatusInternalServerError ||
			json.Unmarshal(w.Body.Bytes(), &problem) != nil ||
			problem.Status != http.StatusInternalServerError || problem.Code == "dependency_unavailable" {
			t.Fatalf("canceled confirm returned %d (%s), want 500 without dependency_unavailable", w.Code, w.Body.String())
		}
	})
}

type cancelOnInsert struct {
	cancel    context.CancelFunc
	triggered bool
}

func (c *cancelOnInsert) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if c.cancel != nil && strings.Contains(data.SQL, "INSERT INTO confirmations") {
		c.triggered = true
		c.cancel()
	}
	return ctx
}

func (*cancelOnInsert) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}
