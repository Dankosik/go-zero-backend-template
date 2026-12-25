//go:build integration

package authentication_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"net/http"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	identity "example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/browser"
	local "example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
	identitytest "example.com/backend/tests/fixtures/oidc"
	"example.com/backend/tests/fixtures/probe"
)

func captureLogs(t testing.TB) *probe.SyncBuffer {
	t.Helper()
	buf := &probe.SyncBuffer{}
	prev := slog.Default()
	slog.SetDefault(local.NewLogger(buf))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return buf
}

type sessionTest struct {
	provider *identitytest.Provider
	pool     *pgxpool.Pool
	cfg      browser.Config
	account  uuid.UUID
}

func (s authSuite) newSessionTest(t *testing.T) sessionTest {
	t.Helper()
	pool := identitytest.Pool(t, s.dsn)
	identitytest.Apply(t, pool, "internal/platform/identity/browser/schema.sql")
	p := identitytest.New(t, "portal", "api", "write")
	key := make([]byte, 32)
	_, _ = rand.Read(key)
	return sessionTest{provider: p, pool: pool, account: uuid.New(), cfg: sessionConfig(key, p.Now)}
}

func sessionConfig(key []byte, now func() time.Time) browser.Config {
	return browser.Config{
		Origin: origin, ClientID: "portal", Audience: "api", Scope: "write",
		ClientSecret: identitytest.Secret, Now: now, IdleTTL: time.Hour, AbsoluteTTL: 2 * time.Hour,
		AttemptTTL: time.Minute, TokenTimeout: 3 * time.Second,
		CookieKey: key,
	}
}

func (f sessionTest) replica(t *testing.T) *sessionReplica {
	t.Helper()
	return f.withPool(t, f.pool.Config())
}

func (f sessionTest) withPool(t *testing.T, cfg *pgxpool.Config) *sessionReplica {
	t.Helper()
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	trust, err := identity.NewTrust(identity.Config{
		Issuer: f.provider.Issuer, Roots: f.provider.Roots, MaxAge: 5 * time.Second,
		RefreshInterval: time.Second, Timeout: 2 * time.Second, MaxBytes: 65536, Now: f.cfg.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(trust.Close)
	srv, err := browser.New(f.cfg, trust, pool, func(_ context.Context, q browser.AccountQuery) (uuid.UUID, error) {
		if q.Issuer != f.provider.Issuer || q.Subject != "employee" {
			t.Error("session identity changed")
			return uuid.Nil(), browser.ErrForbidden
		}
		return f.account, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /account", func(w http.ResponseWriter, r *http.Request) {
		id, ok := browser.AccountID(r.Context())
		if !ok || id != f.account {
			t.Error("protected request changed the local account")
		}
		w.WriteHeader(http.StatusOK)
	})
	server, err := web.New(local.Config{Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 2000, MaxBytes: 65536, MaxConcurrent: 8}.Server(), srv.Handler(mux))
	if err != nil {
		t.Fatal(err)
	}
	return &sessionReplica{Handler: server, pool: pool, trust: trust}
}

type sessionReplica struct {
	http.Handler
	pool  *pgxpool.Pool
	trust *identity.Trust
}

func (f sessionTest) login(t *testing.T, s *sessionReplica, sid string, previous ...*http.Cookie) *http.Cookie {
	t.Helper()
	w := expect(t, s, get("/auth/login", previous...), 302)
	location := w.Header().Get("Location")
	binding := cookie(t, w, http.SameSiteLaxMode)
	callback := f.provider.Authorize(t, location, "employee", sid)
	w = expect(t, s, get(callback, append(previous, binding)...), 303)
	return cookie(t, w, http.SameSiteStrictMode)
}

func (f sessionTest) check(t *testing.T, s *sessionReplica, c *http.Cookie, touch bool, status int) {
	t.Helper()
	if touch {
		expect(t, s, get("/account", c), status)
		return
	}
	w := expect(t, s, get(session, c), status)
	if status == http.StatusOK && !bytes.Contains(w.Body.Bytes(), []byte(f.account.String())) {
		t.Fatal("session changed the local account")
	}
}

func (s authSuite) testSessionProtectionAndCheckConstraints(t *testing.T) {
	f := s.newSessionTest(t)
	ctx := t.Context()
	rep := f.replica(t)
	c1 := f.login(t, rep, "device-a")
	c2 := f.login(t, rep, "device-b")
	expect(t, rep, post(logout, c1, ""), 204)
	f.check(t, rep, c1, false, 401)
	f.check(t, rep, c2, false, 200)
	if _, err := f.pool.Exec(ctx, "UPDATE identity_sessions SET account_id=$1", uuid.New()); err != nil {
		t.Fatal(err)
	}
	f.check(t, rep, c2, false, 403)
	_, err := f.pool.Exec(ctx, `INSERT INTO identity_sessions
		(cookie_hash, account_id, issuer, client_id, subject, sid, idle_until, absolute_until)
		VALUES (sha256('nil-account'::bytea), '00000000-0000-0000-0000-000000000000', $1, $2, 'u', 'sid',
		        clock_timestamp()+interval '1 minute', clock_timestamp()+interval '1 minute')`, f.provider.Issuer, f.cfg.ClientID)
	if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != pgerrcode.CheckViolation {
		t.Fatalf("nil account_id insert = %v, want check violation 23514", err)
	}
}

func (s authSuite) testSessionTableRejectsUnrelatedRole(t *testing.T) {
	f := s.newSessionTest(t)
	ctx := t.Context()
	tx, err := f.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		_ = tx.Rollback(cleanCtx)
	}()
	role := "outsider_" + uuid.New().String()[:8]
	schema := f.pool.Config().ConnConfig.RuntimeParams["search_path"]
	if _, err := tx.Exec(ctx, "CREATE ROLE "+role+"; GRANT USAGE ON SCHEMA "+schema+" TO "+role+"; SET LOCAL ROLE "+role); err != nil {
		t.Fatal(err)
	}
	_, err = tx.Exec(ctx, "SELECT cookie_hash FROM identity_sessions")
	if denied, ok := errors.AsType[*pgconn.PgError](err); !ok || denied.Code != pgerrcode.InsufficientPrivilege {
		t.Fatalf("expected insufficient_privilege, got %v", err)
	}
}

func (s authSuite) testPruneSkipsLockedRowsAndDeletesInBatches(t *testing.T) {
	f := s.newSessionTest(t)
	ctx := t.Context()
	cfg := f.pool.Config().Copy()
	cfg.ConnConfig.RuntimeParams["lock_timeout"] = "75ms"
	cfg.ConnConfig.RuntimeParams["statement_timeout"] = "250ms"
	rep := f.withPool(t, cfg)

	live := f.login(t, rep, "live")
	if _, err := f.pool.Exec(ctx, `INSERT INTO identity_sessions
		(cookie_hash, account_id, issuer, client_id, subject, sid, idle_until, absolute_until)
		SELECT sha256(('s' || g)::bytea), gen_random_uuid(), $1, $2, 'u', 'sid',
		       clock_timestamp()-interval '1 minute', clock_timestamp()-interval '1 minute'
		FROM generate_series(1, 1005) g`, f.provider.Issuer, f.cfg.ClientID); err != nil {
		t.Fatal(err)
	}

	hold, err := f.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		_ = hold.Rollback(cleanCtx)
	}()
	if _, err := hold.Exec(ctx, "SELECT 1 FROM identity_sessions WHERE cookie_hash=sha256('s1'::bytea) FOR UPDATE"); err != nil {
		t.Fatal(err)
	}

	if err := browser.PruneSessions(ctx, rep.pool); err != nil {
		t.Fatalf("PruneSessions failed with locked expired row: %v", err)
	}
	var sessions int
	if err := f.pool.QueryRow(ctx, "SELECT count(*) FROM identity_sessions").Scan(&sessions); err != nil || sessions != 2 {
		t.Fatalf("sessions remaining = %d, want 2 (1 live + 1 locked expired) (%v)", sessions, err)
	}
	if err := hold.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := browser.PruneSessions(ctx, rep.pool); err != nil {
		t.Fatal(err)
	}
	if err := f.pool.QueryRow(ctx, "SELECT count(*) FROM identity_sessions").Scan(&sessions); err != nil || sessions != 1 {
		t.Fatalf("sessions after unlock = %d, want 1 (%v)", sessions, err)
	}
	f.check(t, rep, live, false, 200)
}

func (s authSuite) testReadyRequiresEveryBrowserPrivilege(t *testing.T) {
	f := s.newSessionTest(t)
	ctx := t.Context()
	schema := f.pool.Config().ConnConfig.RuntimeParams["search_path"]
	role := schema + "_ready_app"
	if _, err := f.pool.Exec(ctx, "CREATE ROLE "+role+
		"; GRANT USAGE ON SCHEMA "+schema+" TO "+role+
		"; GRANT SELECT, INSERT, UPDATE, DELETE ON identity_sessions TO "+role); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		if _, err := f.pool.Exec(cleanCtx, "DROP OWNED BY "+role+"; DROP ROLE "+role); err != nil {
			t.Errorf("drop role %s: %v", role, err)
		}
	})
	roleCfg := f.pool.Config().Copy()
	roleCfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, "SET ROLE "+role)
		return err
	}
	rolePool, err := pgxpool.NewWithConfig(ctx, roleCfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rolePool.Close)
	if !browser.Ready(ctx, rolePool) {
		t.Fatal("Ready returned false with all required browser grants")
	}
	for _, priv := range []string{"SELECT", "INSERT", "UPDATE", "DELETE"} {
		t.Run("identity_sessions/"+priv, func(t *testing.T) {
			subCtx := t.Context()
			if _, err := f.pool.Exec(subCtx, "REVOKE "+priv+" ON identity_sessions FROM "+role); err != nil {
				t.Fatal(err)
			}
			restored := false
			t.Cleanup(func() {
				if restored {
					return
				}
				cleanCtx, cancel := cleanupContext(t)
				defer cancel()
				if _, err := f.pool.Exec(cleanCtx, "GRANT "+priv+" ON identity_sessions TO "+role); err != nil {
					t.Errorf("restore %s on identity_sessions for %s: %v", priv, role, err)
				}
			})
			if browser.Ready(subCtx, rolePool) {
				t.Fatalf("Ready returned true after revoking %s on identity_sessions", priv)
			}
			if _, err := f.pool.Exec(subCtx, "GRANT "+priv+" ON identity_sessions TO "+role); err != nil {
				t.Fatal(err)
			}
			restored = true
			if !browser.Ready(subCtx, rolePool) {
				t.Fatalf("Ready returned false after restoring %s on identity_sessions", priv)
			}
		})
	}
}
