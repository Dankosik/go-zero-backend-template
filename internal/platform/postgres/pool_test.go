package postgres_test

import (
	"context"
	"crypto/x509"
	"errors"
	"maps"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
)

const filePassword = " pgxTestCanary+%?&user=other@host "

func testFile(t *testing.T, name, contents string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func testConfig(t *testing.T) (context.Context, postgres.Config, *x509.Certificate) {
	t.Helper()
	postgrestest.UnsetEnv(t)
	caFile, ca := postgrestest.WriteLoopbackCA(t, t.TempDir(), "CA +&sslmode=disable.pem", "postgres.test")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx, postgres.Config{
		Address: "127.0.0.1:55432", Database: "ledger2", User: "ledger2_app", MaxConns: 1,
		CAFile:       caFile,
		PasswordFile: testFile(t, "password", filePassword+"\r\n"),
	}, ca
}

type cancelOnAcquireEnd struct {
	cancel context.CancelFunc
}

func (cancelOnAcquireEnd) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return ctx
}

func (cancelOnAcquireEnd) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (cancelOnAcquireEnd) TraceAcquireStart(ctx context.Context, _ *pgxpool.Pool, _ pgxpool.TraceAcquireStartData) context.Context {
	return ctx
}

func (c cancelOnAcquireEnd) TraceAcquireEnd(context.Context, *pgxpool.Pool, pgxpool.TraceAcquireEndData) {
	c.cancel()
}

func TestAcquireSkipsPoolWithoutBudget(t *testing.T) {
	ctx, cfg, _ := testConfig(t)
	db, err := postgres.NewPool(ctx, "ledger2", cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if conn, err := (postgres.Observer{}).Acquire(ctx, time.Second, 0); conn != nil || !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("nil pool got connection=%t, err=%v", conn != nil, err)
	}
	obs := postgres.Observer{Pool: db}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if conn, err := obs.Acquire(canceled, time.Second, 0); conn != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled caller got connection=%t, err=%v", conn != nil, err)
	}
	expired, stopExpired := context.WithDeadline(ctx, time.Now().Add(-time.Second))
	defer stopExpired()
	if conn, err := obs.Acquire(expired, time.Second, 0); conn != nil || !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, postgres.ErrAcquireTimeout) {
		t.Fatalf("expired parent got connection=%t, err=%v", conn != nil, err)
	}
	if conn, err := obs.Acquire(ctx, 0, 0); conn != nil || !errors.Is(err, postgres.ErrAcquireTimeout) || errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
		t.Fatalf("expired wait got connection=%t, err=%v, parent=%v", conn != nil, err, ctx.Err())
	}
	if conn, err := obs.Acquire(ctx, -time.Millisecond, 0); conn != nil || !errors.Is(err, postgres.ErrAcquireTimeout) || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("negative wait got connection=%t, err=%v", conn != nil, err)
	}
	if stats := db.Stat(); stats.CanceledAcquireCount() != 0 || stats.TotalConns() != 0 {
		t.Fatal("attempted pool acquisition without a budget")
	}

	targetCfg := db.Config()
	targetCfg.BeforeConnect = func(context.Context, *pgx.ConnConfig) error { return postgres.ErrTarget }
	targetPool, err := pgxpool.NewWithConfig(ctx, targetCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer targetPool.Close()
	if conn, err := (postgres.Observer{Pool: targetPool}).Acquire(ctx, time.Second, 0); conn != nil || !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("target failure acquire got connection=%t, err=%v", conn != nil, err)
	} else if kind, cause := postgres.Classify(ctx, err); kind != postgres.Unavailable || cause != "target" {
		t.Fatalf("target failure acquire classified as (%v, %q), want (Unavailable, target)", kind, cause)
	}

	raceParent, cancelRace := context.WithCancel(ctx)
	defer cancelRace()
	unblockConnect := make(chan struct{})
	raceCfg := db.Config()
	raceCfg.ConnConfig.Tracer = cancelOnAcquireEnd{cancel: cancelRace}
	raceCfg.BeforeConnect = func(connectCtx context.Context, _ *pgx.ConnConfig) error {
		select {
		case <-unblockConnect:
		case <-connectCtx.Done():
		}
		return errors.New("connect interrupted")
	}
	racePool, err := pgxpool.NewWithConfig(ctx, raceCfg)
	if err != nil {
		close(unblockConnect)
		t.Fatal(err)
	}
	defer racePool.Close()
	defer close(unblockConnect)
	if conn, err := (postgres.Observer{Pool: racePool}).Acquire(raceParent, 50*time.Millisecond, 0); conn != nil || !errors.Is(err, context.Canceled) || errors.Is(err, postgres.ErrAcquireTimeout) {
		t.Fatalf("parent cancel racing wait expiry got connection=%t, err=%v, want context.Canceled", conn != nil, err)
	}

	db.Close()
	if conn, err := obs.Acquire(ctx, time.Second, 0); conn != nil || err == nil {
		t.Fatalf("closed pool acquire got connection=%t, err=%v", conn != nil, err)
	} else if kind, cause := postgres.Classify(ctx, err); kind != postgres.Unavailable || cause != "failed" {
		t.Fatalf("closed pool acquire classified as (%v, %q), want (Unavailable, failed)", kind, cause)
	}
}

func TestNewPoolUsesOnlyTheConfiguredApplicationSession(t *testing.T) {
	ctx, base, ca := testConfig(t)
	roots := x509.NewCertPool()
	roots.AddCert(ca)
	for _, host := range []string{"127.0.0.1", "::1", "postgres.test"} {
		t.Run(host, func(t *testing.T) {
			cfg := base
			cfg.MaxConns = 3
			cfg.Address = net.JoinHostPort(host, "55432")
			pool, err := postgres.NewPool(ctx, "ledger2", cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer pool.Close()
			p := pool.Config()
			if p.MaxConns != 3 || p.MinConns != 0 || p.MinIdleConns != 0 || pool.Stat().TotalConns() != 0 {
				t.Fatal("expected a lazy pool with a three-connection limit")
			}
			conn := p.ConnConfig
			if conn.Host != host || conn.Port != 55432 || conn.Database != cfg.Database || conn.User != cfg.User || len(conn.Fallbacks) != 0 {
				t.Fatal("unexpected application target or fallback")
			}
			if conn.Password != filePassword || strings.Contains(p.ConnString(), "pgxTestCanary") {
				t.Fatal("expected the literal file password kept out of the DSN")
			}
			if conn.RequireAuth != "scram-sha-256" || conn.SSLCertMode != "disable" {
				t.Fatal("expected SCRAM without client certificates")
			}
			secure := conn.TLSConfig
			if secure == nil || secure.InsecureSkipVerify || secure.ServerName != host || !roots.Equal(secure.RootCAs) {
				t.Fatal("expected TLS with certificate and host verification")
			}
			want := map[string]string{
				"lock_timeout":                        "75ms",
				"statement_timeout":                   "250ms",
				"idle_in_transaction_session_timeout": "2s",
			}
			if conn.ConnectTimeout != 500*time.Millisecond || !maps.Equal(conn.RuntimeParams, want) {
				t.Fatalf("connect timeout %v, session settings %v", conn.ConnectTimeout, conn.RuntimeParams)
			}
		})
	}
}

func TestNewMigrationPoolRequiresOneMigratorSession(t *testing.T) {
	ctx, cfg, _ := testConfig(t)
	cfg.User = "ledger2_migrator"
	cfg.MaxConns = 2
	requireMigrationRefusal(t, ctx, "ledger2", cfg, postgres.ErrConfig)
	cfg.MaxConns = 1
	db, err := postgres.NewMigrationPool(ctx, "ledger2", cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if stats := db.Stat(); stats.MaxConns() != 1 || stats.TotalConns() != 0 {
		t.Fatalf("expected a lazy single-session migration handle, got %+v", stats)
	}
	params := db.Config().ConnConfig.RuntimeParams
	if params["lock_timeout"] != "1s" || params["statement_timeout"] != "5s" {
		t.Fatalf("migration lock timeout %q, statement timeout %q", params["lock_timeout"], params["statement_timeout"])
	}
}

func requirePoolRefusal(t *testing.T, ctx context.Context, owner string, cfg postgres.Config, want error) {
	t.Helper()
	pool, err := postgres.NewPool(ctx, owner, cfg)
	if pool != nil {
		pool.Close()
	}
	if pool != nil || !errors.Is(err, want) {
		t.Errorf("NewPool returned handle=%t, error=%v, want nil and %v", pool != nil, err, want)
	}
}

func requireMigrationRefusal(t *testing.T, ctx context.Context, owner string, cfg postgres.Config, want error) {
	t.Helper()
	db, err := postgres.NewMigrationPool(ctx, owner, cfg)
	if db != nil {
		db.Close()
	}
	if db != nil || !errors.Is(err, want) {
		t.Errorf("NewMigrationPool returned handle=%t, error=%v, want nil and %v", db != nil, err, want)
	}
}

func requireRefusal(t *testing.T, ctx context.Context, owner string, cfg postgres.Config, want error) {
	t.Helper()
	cfg.User = owner + "_app"
	requirePoolRefusal(t, ctx, owner, cfg, want)
	cfg.User = owner + "_worker"
	if pool, err := postgres.NewWorkerPool(ctx, owner, cfg); pool != nil || !errors.Is(err, want) {
		if pool != nil {
			pool.Close()
		}
		t.Errorf("NewWorkerPool returned handle=%t, error=%v, want nil and %v", pool != nil, err, want)
	}
	cfg.User = owner + "_migrator"
	requireMigrationRefusal(t, ctx, owner, cfg, want)
}

func TestConstructorsRequireTheSelectedOwnerAndRole(t *testing.T) {
	ctx, base, _ := testConfig(t)
	for _, user := range []string{"", "postgres", "other_app", "other_migrator", "ledger2_app", "ledger2_migrator", "ledger2_worker"} {
		t.Run("user_"+user, func(t *testing.T) {
			cfg := base
			cfg.User = user
			if user != "ledger2_app" {
				requirePoolRefusal(t, ctx, cfg.Database, cfg, postgres.ErrConfig)
			}
			if user != "ledger2_migrator" {
				requireMigrationRefusal(t, ctx, cfg.Database, cfg, postgres.ErrConfig)
			}
		})
	}
}

func TestConstructorsRequireLiveBoundedContext(t *testing.T) {
	ctx, cfg, _ := testConfig(t)
	requireRefusal(t, context.WithoutCancel(ctx), cfg.Database, cfg, postgres.ErrConfig)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	requireRefusal(t, canceled, cfg.Database, cfg, context.Canceled)
	badConnectTimeout := cfg
	badConnectTimeout.ConnectTimeoutMillis = -1
	requireRefusal(t, canceled, cfg.Database, badConnectTimeout, context.Canceled)
	badLockTimeout := cfg
	badLockTimeout.LockTimeoutMillis = -1
	requireRefusal(t, canceled, cfg.Database, badLockTimeout, context.Canceled)
	badMigrationPool := cfg
	badMigrationPool.MaxConns = 2
	requireMigrationRefusal(t, canceled, cfg.Database, badMigrationPool, context.Canceled)
	expired, cancel := context.WithDeadline(ctx, time.Now().Add(-time.Second))
	defer cancel()
	requireRefusal(t, expired, cfg.Database, cfg, context.DeadlineExceeded)
}

func TestConstructorsRejectInvalidTargets(t *testing.T) {
	ctx, base, _ := testConfig(t)
	requireRefusal(t, ctx, "other", base, postgres.ErrConfig)
	for _, owner := range []string{"", "1owner", "Upper", "../other", "owner?user=other", strings.Repeat("x", 32)} {
		t.Run("owner_"+owner, func(t *testing.T) {
			cfg := base
			cfg.Database = owner
			requireRefusal(t, ctx, owner, cfg, postgres.ErrConfig)
		})
	}
	for _, addr := range []string{"", "db.test,other.test:5432", "db.test:5432?sslmode=disable"} {
		t.Run("address_"+addr, func(t *testing.T) {
			cfg := base
			cfg.Address = addr
			requireRefusal(t, ctx, cfg.Database, cfg, postgres.ErrConfig)
		})
	}
	for _, limit := range []int32{-1, 0, 1 << 18} {
		cfg := base
		cfg.MaxConns = limit
		requireRefusal(t, ctx, cfg.Database, cfg, postgres.ErrConfig)
	}
}

func TestConstructorsRejectInvalidFiles(t *testing.T) {
	ctx, base, _ := testConfig(t)
	dir := t.TempDir()
	t.Chdir(dir)
	if err := os.Symlink(base.CAFile, "system"); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"", filepath.Join(dir, "missing"), dir, "system", testFile(t, "ca.pem", "invalid certificate")} {
		cfg := base
		cfg.CAFile = path
		requireRefusal(t, ctx, cfg.Database, cfg, postgres.ErrConfig)
	}
	for _, path := range []string{"", filepath.Join(dir, "missing"), testFile(t, "empty", "")} {
		cfg := base
		cfg.PasswordFile = path
		requireRefusal(t, ctx, cfg.Database, cfg, postgres.ErrConfig)
	}
}

func TestConstructorsRejectAmbientPostgresSettings(t *testing.T) {
	ctx, cfg, _ := testConfig(t)
	for key, value := range map[string]string{
		"PGUSER": "ledger2_migrator", "PGHOST": "other", "PGSSLMODE": "disable",
		"PGOPTIONS": "-c role=ledger2_migrator", "PGSERVICE": "default", "PGPASSWORD": "",
	} {
		t.Run(key, func(t *testing.T) {
			t.Setenv(key, value)
			requireRefusal(t, ctx, cfg.Database, cfg, postgres.ErrConfig)
		})
	}
}

func TestNewPoolIgnoresAmbientHomeRootCert(t *testing.T) {
	ctx, cfg, ca := testConfig(t)
	roots := x509.NewCertPool()
	roots.AddCert(ca)

	writeAmbient := func(t *testing.T, data []byte, mode os.FileMode) string {
		t.Helper()
		home := t.TempDir()
		pgDir := filepath.Join(home, ".postgresql")
		if err := os.MkdirAll(pgDir, 0o700); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(pgDir, "root.crt")
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		if mode != 0o600 {
			if err := os.Chmod(path, mode); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(path, 0o600) })
		}
		t.Setenv("HOME", home)
		return path
	}

	assertConfiguredTLS := func(t *testing.T, pool *pgxpool.Pool) {
		t.Helper()
		secure := pool.Config().ConnConfig.TLSConfig
		if secure == nil {
			t.Fatal("expected TLSConfig to be set")
		}
		if secure.ClientCAs != nil {
			t.Fatal("ambient $HOME/.postgresql/root.crt leaked into TLSConfig.ClientCAs")
		}
		if !roots.Equal(secure.RootCAs) {
			t.Fatal("TLSConfig.RootCAs did not match configured CAFile")
		}
	}

	t.Run("invalid_pem", func(t *testing.T) {
		writeAmbient(t, []byte("invalid certificate"), 0o600)
		pool, err := postgres.NewPool(ctx, cfg.Database, cfg)
		if err != nil {
			t.Fatalf("NewPool failed with invalid ambient root.crt: %v", err)
		}
		defer pool.Close()
		assertConfiguredTLS(t, pool)
	})

	if os.Geteuid() != 0 {
		t.Run("unreadable", func(t *testing.T) {
			writeAmbient(t, []byte("unreadable"), 0o000)
			pool, err := postgres.NewPool(ctx, cfg.Database, cfg)
			if err != nil {
				t.Fatalf("NewPool failed with unreadable ambient root.crt: %v", err)
			}
			defer pool.Close()
			assertConfiguredTLS(t, pool)
		})
	}

	t.Run("valid_pem", func(t *testing.T) {
		home := t.TempDir()
		pgDir := filepath.Join(home, ".postgresql")
		if err := os.MkdirAll(pgDir, 0o700); err != nil {
			t.Fatal(err)
		}
		_, ambientCA := postgrestest.WriteLoopbackCA(t, pgDir, "root.crt", "ambient.test")
		t.Setenv("HOME", home)

		pool, err := postgres.NewPool(ctx, cfg.Database, cfg)
		if err != nil {
			t.Fatalf("NewPool failed with valid ambient root.crt: %v", err)
		}
		defer pool.Close()
		assertConfiguredTLS(t, pool)
		if _, err := ambientCA.Verify(x509.VerifyOptions{
			Roots:   pool.Config().ConnConfig.TLSConfig.RootCAs,
			DNSName: "ambient.test",
		}); err == nil {
			t.Fatal("ambient $HOME/.postgresql/root.crt was trusted by TLSConfig.RootCAs")
		}
	})
}

func TestClosePool(t *testing.T) {
	ctx, cfg, _ := testConfig(t)
	if err := postgres.ClosePool(ctx, nil); err != nil {
		t.Fatalf("ClosePool(nil) = %v, want nil", err)
	}
	pool, err := postgres.NewPool(ctx, cfg.Database, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := postgres.ClosePool(ctx, pool); err != nil {
		t.Fatalf("ClosePool(pool) = %v, want nil", err)
	}
	if !postgrestest.IsClosedPool(ctx, pool) {
		t.Fatal("ClosePool returned nil without closing pool")
	}
}

func TestConfigCustomAndInvalidTimeouts(t *testing.T) {
	ctx, base, _ := testConfig(t)

	custom := base
	custom.ConnectTimeoutMillis = 1200
	custom.LockTimeoutMillis = 150
	custom.StatementTimeoutMillis = 1500
	custom.IdleInTxTimeoutMillis = 5000
	custom.WriteLockTimeoutMillis = 900
	custom.WriteStatementTimeoutMillis = 2000
	pool, err := postgres.NewPool(ctx, "ledger2", custom)
	if err != nil {
		t.Fatalf("NewPool with custom timeouts: %v", err)
	}
	defer pool.Close()
	connCfg := pool.Config().ConnConfig
	wantParams := map[string]string{
		"lock_timeout":                        "150ms",
		"statement_timeout":                   "1500ms",
		"idle_in_transaction_session_timeout": "5s",
	}
	if connCfg.ConnectTimeout != 1200*time.Millisecond || !maps.Equal(connCfg.RuntimeParams, wantParams) {
		t.Fatalf("connect=%v params=%v, want 1.2s and %v", connCfg.ConnectTimeout, connCfg.RuntimeParams, wantParams)
	}

	migCfg := custom
	migCfg.User = "ledger2_migrator"
	migPool, err := postgres.NewMigrationPool(ctx, "ledger2", migCfg)
	if err != nil {
		t.Fatalf("NewMigrationPool with custom timeouts: %v", err)
	}
	defer migPool.Close()
	migParams := migPool.Config().ConnConfig.RuntimeParams
	wantMigParams := map[string]string{
		"lock_timeout":      "150ms",
		"statement_timeout": "1500ms",
	}
	if !maps.Equal(migParams, wantMigParams) {
		t.Fatalf("migration params=%v, want %v", migParams, wantMigParams)
	}

	for _, tc := range []struct {
		name  string
		field string
		apply func(*postgres.Config)
	}{
		{"negative_connect", "ConnectTimeoutMillis", func(c *postgres.Config) { c.ConnectTimeoutMillis = -1 }},
		{"excessive_connect", "ConnectTimeoutMillis", func(c *postgres.Config) { c.ConnectTimeoutMillis = 60001 }},
		{"negative_lock", "LockTimeoutMillis", func(c *postgres.Config) { c.LockTimeoutMillis = -1 }},
		{"excessive_lock", "LockTimeoutMillis", func(c *postgres.Config) { c.LockTimeoutMillis = 60001 }},
		{"negative_statement", "StatementTimeoutMillis", func(c *postgres.Config) { c.StatementTimeoutMillis = -1 }},
		{"excessive_statement", "StatementTimeoutMillis", func(c *postgres.Config) { c.StatementTimeoutMillis = 300001 }},
		{"negative_idle", "IdleInTxTimeoutMillis", func(c *postgres.Config) { c.IdleInTxTimeoutMillis = -1 }},
		{"excessive_idle", "IdleInTxTimeoutMillis", func(c *postgres.Config) { c.IdleInTxTimeoutMillis = 300001 }},
		{"negative_write_lock", "WriteLockTimeoutMillis", func(c *postgres.Config) { c.WriteLockTimeoutMillis = -1 }},
		{"excessive_write_lock", "WriteLockTimeoutMillis", func(c *postgres.Config) { c.WriteLockTimeoutMillis = 60001 }},
		{"negative_write_statement", "WriteStatementTimeoutMillis", func(c *postgres.Config) { c.WriteStatementTimeoutMillis = -1 }},
		{"excessive_write_statement", "WriteStatementTimeoutMillis", func(c *postgres.Config) { c.WriteStatementTimeoutMillis = 300001 }},
		{"multiple_invalid", "LockTimeoutMillis", func(c *postgres.Config) {
			c.LockTimeoutMillis = -1
			c.StatementTimeoutMillis = -1
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base
			tc.apply(&cfg)
			for _, ctor := range []struct {
				role string
				open func(context.Context, string, postgres.Config) (*pgxpool.Pool, error)
			}{
				{"ledger2_app", postgres.NewPool},
				{"ledger2_worker", postgres.NewWorkerPool},
				{"ledger2_migrator", postgres.NewMigrationPool},
			} {
				cfg.User = ctor.role
				pool, err := ctor.open(ctx, cfg.Database, cfg)
				if pool != nil {
					pool.Close()
				}
				want := tc.field + " (milliseconds): postgres_config"
				if pool != nil || !errors.Is(err, postgres.ErrConfig) || err.Error() != want {
					t.Errorf("%s returned handle=%t, err=%v, want nil and %q wrapping ErrConfig", ctor.role, pool != nil, err, want)
				}
			}
		})
	}
}
