//go:build auth

package browser

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/identitytest"
)

type sessionTest struct {
	provider *identitytest.Provider
	pool     *pgxpool.Pool
	cfg      Config
	account  uuid.UUID
}

func newSessionTest(t *testing.T) sessionTest {
	t.Helper()
	pool := identitytest.Pool(t)
	identitytest.Apply(t, pool, "schema.sql", "attempts.sql")
	p := identitytest.New(t, "portal", "api", "write")
	key := make([]byte, 32)
	rand.Read(key)
	return sessionTest{provider: p, pool: pool, account: uuid.New(), cfg: sessionConfig(key, p.Now)}
}

func sessionConfig(key []byte, now func() time.Time) Config {
	return Config{
		Origin: "https://app.example.invalid", ClientID: "portal", Audience: "api", Scope: "write",
		ClientSecret: identitytest.Secret, Now: now, IdleTTL: time.Hour, AbsoluteTTL: 2 * time.Hour,
		AttemptTTL: time.Minute, RefreshBefore: time.Minute, RefreshTimeout: 3 * time.Second,
		ActiveKey: "v1", Keys: map[string][]byte{"v1": key},
	}
}

func (f sessionTest) replica(t *testing.T) *Server {
	t.Helper()
	return f.withPool(t, f.pool.Config())
}

func (f sessionTest) withPool(t *testing.T, cfg *pgxpool.Config) *Server {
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
	s, err := New(f.cfg, trust, pool, func(context.Context, string, string, bool) (uuid.UUID, error) {
		return f.account, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func (f sessionTest) login(t *testing.T, s *Server, sid string, previous []byte) string {
	t.Helper()
	raw := f.provider.Access(t, "employee", sid, s.cfg.Audience)
	access, err := s.trust.Access(t.Context(), raw, identity.Profile{ClientID: s.cfg.ClientID, Audience: s.cfg.Audience})
	if err != nil {
		t.Fatal(err)
	}
	id := identity.Principal{Issuer: access.Issuer, Subject: access.Subject, SID: sid}
	state := rand.Text()
	if _, err := s.pool.Exec(t.Context(), `INSERT INTO identity_attempts
		(state_hash, binding_hash, issuer, client_id, origin, signing_out, previous, verifier, nonce, claimed, expires_at)
		VALUES ($1, $2, $3, $4, $5, false, $6, 'verifier', 'original-nonce', true, clock_timestamp()+interval '1 minute')`,
		cookieHash(state), cookieHash(rand.Text()), access.Issuer, s.cfg.ClientID, s.cfg.Origin, previous); err != nil {
		t.Fatal(err)
	}
	cookie, err := s.create(t.Context(), attempt{state: state, nonce: "original-nonce", previousSessionHash: previous}, f.account, id, access, raw, "refresh-secret")
	if err != nil {
		t.Fatal(err)
	}
	return cookie
}

func (f sessionTest) check(t *testing.T, s *Server, cookie string, touch bool, want error) {
	t.Helper()
	account, access, err := s.load(t.Context(), cookie, touch)
	if !errors.Is(err, want) {
		t.Fatalf("load error = %v, want %v", err, want)
	}
	if want == nil {
		if account != f.account || access.Subject != "employee" || !access.HasScope("write") {
			t.Fatal("account or identity changed")
		}
	} else if account != uuid.Nil || access != (identity.Access{}) {
		t.Fatal("failed load exposed a principal")
	}
}

func TestSessionProtectionReplacementAndRevocation(t *testing.T) {
	f := newSessionTest(t)
	ctx := t.Context()
	s := f.replica(t)
	old := f.login(t, s, "device-a", nil)
	cookie := f.login(t, s, "device-a", cookieHash(old))
	f.check(t, s, old, false, identity.ErrInvalid)
	f.check(t, s, cookie, false, nil)
	var stored, digest, sealed []byte
	if err := f.pool.QueryRow(ctx, "SELECT row_to_json(s)::text, cookie_hash, sealed FROM identity_sessions s").Scan(&stored, &digest, &sealed); err != nil {
		t.Fatal(err)
	}
	header, _, _ := strings.Cut(f.provider.SignAccess(t, nil), ".")
	for _, secret := range []string{cookie, "refresh-secret", "original-nonce", header} {
		if bytes.Contains(stored, []byte(secret)) || bytes.Contains(digest, []byte(secret)) || bytes.Contains(sealed, []byte(secret)) {
			t.Fatal("plaintext credential present in PostgreSQL")
		}
	}
	key := make([]byte, 32)
	rand.Read(key)
	f.cfg.Keys["v2"], f.cfg.ActiveKey = key, "v2"
	rotated := f.replica(t)
	f.check(t, rotated, cookie, false, nil)
	other := f.login(t, rotated, "device-b", nil)
	delete(f.cfg.Keys, "v1")
	retired := f.replica(t)
	f.check(t, retired, cookie, false, identity.ErrUnavailable)
	f.check(t, retired, other, false, nil)
	if refresh, unavailable, err := retired.revoke(ctx, cookie, ""); err != nil || refresh != "" || !unavailable {
		t.Fatal("key loss prevented local logout")
	}
	f.check(t, s, cookie, false, identity.ErrInvalid)
	if _, err := f.pool.Exec(ctx, "UPDATE identity_sessions SET account_id=$1", uuid.New()); err != nil {
		t.Fatal(err)
	}
	f.check(t, rotated, other, false, identity.ErrUnavailable)
	_, err := f.pool.Exec(ctx, `INSERT INTO identity_sessions
		(cookie_hash, account_id, issuer, client_id, subject, sid, key_id, sealed, idle_until, absolute_until)
		VALUES (sha256('nil-account'::bytea), '00000000-0000-0000-0000-000000000000', $1, $2, 'u', 'sid', 'v1', '\x00'::bytea,
		        clock_timestamp()+interval '1 minute', clock_timestamp()+interval '1 minute')`, f.provider.Issuer, f.cfg.ClientID)
	if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != "23514" {
		t.Fatalf("nil account_id insert = %v, want check violation 23514", err)
	}
}

func TestSessionExpiryAndCleanup(t *testing.T) {
	f := newSessionTest(t)
	ctx := t.Context()
	f.cfg.IdleTTL = 500 * time.Millisecond
	f.cfg.AbsoluteTTL = 750 * time.Millisecond
	s := f.replica(t)
	a := f.login(t, s, "idle", nil)
	b := f.login(t, s, "absolute", nil)
	deadline := func(cookie string) time.Time {
		t.Helper()
		var idle time.Time
		if err := f.pool.QueryRow(ctx, "SELECT idle_until FROM identity_sessions WHERE cookie_hash=$1", cookieHash(cookie)).Scan(&idle); err != nil {
			t.Fatal(err)
		}
		return idle
	}
	before := deadline(a)
	f.check(t, s, a, false, nil)
	if !before.Equal(deadline(a)) {
		t.Fatal("session probe extended idle expiry")
	}
	before = deadline(b)
	f.check(t, s, b, true, nil)
	if !deadline(b).After(before) {
		t.Fatal("activity did not extend idle expiry")
	}
	if _, err := f.pool.Exec(ctx, `UPDATE identity_sessions SET idle_until=absolute_until+interval '1 hour' WHERE sid='absolute'`); err != nil {
		t.Fatal(err)
	}
	time.Sleep(f.cfg.IdleTTL)
	f.check(t, s, a, true, identity.ErrInvalid)
	time.Sleep(f.cfg.AbsoluteTTL - f.cfg.IdleTTL)
	f.check(t, s, b, true, identity.ErrInvalid)
	c := f.login(t, s, "active", nil)
	if err := PruneSessions(ctx, s.pool); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := f.pool.QueryRow(ctx, "SELECT count(*) FROM identity_sessions").Scan(&count); err != nil || count != 1 {
		t.Fatal("expired sessions were not pruned")
	}
	f.check(t, s, c, true, nil)
}

func TestSessionTableRejectsUnrelatedRole(t *testing.T) {
	f := newSessionTest(t)
	ctx := t.Context()
	tx, err := f.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	role := "outsider_" + uuid.New().String()[:8]
	schema := f.pool.Config().ConnConfig.RuntimeParams["search_path"]
	if _, err := tx.Exec(ctx, "CREATE ROLE "+role+"; GRANT USAGE ON SCHEMA "+schema+" TO "+role+"; SET LOCAL ROLE "+role); err != nil {
		t.Fatal(err)
	}
	for _, query := range []string{"SELECT sealed FROM identity_sessions", "SELECT verifier FROM identity_attempts"} {
		if _, err := tx.Exec(ctx, "SAVEPOINT check_denied"); err != nil {
			t.Fatal(err)
		}
		_, err = tx.Exec(ctx, query)
		var denied *pgconn.PgError
		if !errors.As(err, &denied) || denied.Code != "42501" {
			t.Fatalf("%s: expected insufficient_privilege, got %v", query, err)
		}
		if _, err := tx.Exec(ctx, "ROLLBACK TO SAVEPOINT check_denied"); err != nil {
			t.Fatal(err)
		}
	}
}

func TestPruneSkipsLockedRowsAndDeletesInBatches(t *testing.T) {
	f := newSessionTest(t)
	ctx := t.Context()
	cfg := f.pool.Config().Copy()
	cfg.ConnConfig.RuntimeParams["lock_timeout"] = "75ms"
	cfg.ConnConfig.RuntimeParams["statement_timeout"] = "250ms"
	s := f.withPool(t, cfg)

	live := f.login(t, s, "live", nil)
	if _, err := f.pool.Exec(ctx, `INSERT INTO identity_sessions
		(cookie_hash, account_id, issuer, client_id, subject, sid, key_id, sealed, idle_until, absolute_until)
		SELECT sha256(('s' || g)::bytea), gen_random_uuid(), $1, $2, 'u', 'sid', 'v1', '\x00'::bytea,
		       clock_timestamp()-interval '1 minute', clock_timestamp()-interval '1 minute'
		FROM generate_series(1, 1005) g`, f.provider.Issuer, f.cfg.ClientID); err != nil {
		t.Fatal(err)
	}
	if _, err := f.pool.Exec(ctx, `INSERT INTO identity_attempts
		(state_hash, binding_hash, issuer, client_id, origin, signing_out, verifier, nonce, expires_at)
		SELECT sha256(('a' || g)::bytea), sha256(('b' || g)::bytea), $1, $2, $3, false, 'v', 'n',
		       clock_timestamp()-interval '1 minute'
		FROM generate_series(1, 1005) g`, f.provider.Issuer, f.cfg.ClientID, f.cfg.Origin); err != nil {
		t.Fatal(err)
	}
	if _, err := f.pool.Exec(ctx, `INSERT INTO identity_attempts
		(state_hash, binding_hash, issuer, client_id, origin, signing_out, verifier, nonce, expires_at)
		VALUES (sha256('active-attempt'::bytea), sha256('active-binding'::bytea), $1, $2, $3, false, 'v', 'n',
		        clock_timestamp()+interval '10 minutes')`, f.provider.Issuer, f.cfg.ClientID, f.cfg.Origin); err != nil {
		t.Fatal(err)
	}

	hold, err := f.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hold.Rollback(ctx) }()
	if _, err := hold.Exec(ctx, "SELECT 1 FROM identity_sessions WHERE cookie_hash=sha256('s1'::bytea) FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	if _, err := hold.Exec(ctx, "SELECT 1 FROM identity_attempts WHERE state_hash=sha256('a1'::bytea) FOR UPDATE"); err != nil {
		t.Fatal(err)
	}

	if err := PruneSessions(ctx, s.pool); err != nil {
		t.Fatalf("PruneSessions failed with locked expired row: %v", err)
	}
	if err := PruneAttempts(ctx, s.pool); err != nil {
		t.Fatalf("PruneAttempts failed with locked expired row: %v", err)
	}
	var sessions, attempts int
	if err := f.pool.QueryRow(ctx, "SELECT count(*) FROM identity_sessions").Scan(&sessions); err != nil || sessions != 2 {
		t.Fatalf("sessions remaining = %d, want 2 (1 live + 1 locked expired) (%v)", sessions, err)
	}
	if err := f.pool.QueryRow(ctx, "SELECT count(*) FROM identity_attempts").Scan(&attempts); err != nil || attempts != 2 {
		t.Fatalf("attempts remaining = %d, want 2 (1 active + 1 locked expired) (%v)", attempts, err)
	}
	if err := hold.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := PruneSessions(ctx, s.pool); err != nil {
		t.Fatal(err)
	}
	if err := PruneAttempts(ctx, s.pool); err != nil {
		t.Fatal(err)
	}
	if err := f.pool.QueryRow(ctx, "SELECT count(*) FROM identity_sessions").Scan(&sessions); err != nil || sessions != 1 {
		t.Fatalf("sessions after unlock = %d, want 1 (%v)", sessions, err)
	}
	if err := f.pool.QueryRow(ctx, "SELECT count(*) FROM identity_attempts").Scan(&attempts); err != nil || attempts != 1 {
		t.Fatalf("attempts after unlock = %d, want 1 (%v)", attempts, err)
	}
	f.check(t, s, live, false, nil)

	capture := &sqlCapture{}
	traceCfg := f.pool.Config().Copy()
	traceCfg.ConnConfig.Tracer = capture
	tracedPool, err := pgxpool.NewWithConfig(ctx, traceCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer tracedPool.Close()
	if err := PruneAttempts(ctx, tracedPool); err != nil {
		t.Fatal(err)
	}
	if capture.sql == "" {
		t.Fatal("PruneAttempts did not execute a query")
	}
	planTx, err := f.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = planTx.Rollback(ctx) }()
	if _, err := planTx.Exec(ctx, "SET LOCAL enable_seqscan = off"); err != nil {
		t.Fatal(err)
	}
	if _, err := planTx.Exec(ctx, "PREPARE prune_attempts_plan(integer) AS "+capture.sql); err != nil {
		t.Fatal(err)
	}
	rows, err := planTx.Query(ctx, "EXPLAIN EXECUTE prune_attempts_plan(1000)")
	if err != nil {
		t.Fatal(err)
	}
	var plan strings.Builder
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatal(err)
		}
		plan.WriteString(line)
		plan.WriteByte('\n')
	}
	rows.Close()
	if !strings.Contains(plan.String(), "identity_attempts_expiry") {
		t.Fatalf("PruneAttempts query did not use identity_attempts_expiry index:\n%s", plan.String())
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := PruneSessions(canceled, s.pool); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled PruneSessions = %v, want context.Canceled", err)
	}
	if err := PruneAttempts(canceled, s.pool); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled PruneAttempts = %v, want context.Canceled", err)
	}
}

type sqlCapture struct {
	sql string
}

func (c *sqlCapture) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if strings.Contains(data.SQL, "identity_attempts") {
		c.sql = data.SQL
	}
	return ctx
}

func (*sqlCapture) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestReadyRequiresEveryBrowserPrivilege(t *testing.T) {
	f := newSessionTest(t)
	ctx := t.Context()
	schema := f.pool.Config().ConnConfig.RuntimeParams["search_path"]
	role := schema + "_ready_app"
	if _, err := f.pool.Exec(ctx, "CREATE ROLE "+role+
		"; GRANT USAGE ON SCHEMA "+schema+" TO "+role+
		"; GRANT SELECT, INSERT, UPDATE, DELETE ON identity_attempts, identity_sessions TO "+role); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = f.pool.Exec(cleanup, "DROP OWNED BY "+role+"; DROP ROLE "+role)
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
	if !Ready(ctx, rolePool) {
		t.Fatal("Ready returned false with all required browser grants")
	}
	for _, table := range []string{"identity_sessions", "identity_attempts"} {
		for _, priv := range []string{"SELECT", "INSERT", "UPDATE", "DELETE"} {
			t.Run(table+"/"+priv, func(t *testing.T) {
				if _, err := f.pool.Exec(ctx, "REVOKE "+priv+" ON "+table+" FROM "+role); err != nil {
					t.Fatal(err)
				}
				if Ready(ctx, rolePool) {
					t.Fatalf("Ready returned true after revoking %s on %s", priv, table)
				}
				if _, err := f.pool.Exec(ctx, "GRANT "+priv+" ON "+table+" TO "+role); err != nil {
					t.Fatal(err)
				}
				if !Ready(ctx, rolePool) {
					t.Fatalf("Ready returned false after restoring %s on %s", priv, table)
				}
			})
		}
	}
}
