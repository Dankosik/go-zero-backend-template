package postgres

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/endpoint"
	"example.com/backend/internal/platform/secretfile"
	"example.com/backend/internal/platform/tlsroots"
)

// Config configures a fail-closed PostgreSQL connection pool.
//
// Pool constructors require ctx to carry a deadline, reject ambient PG* environment
// variables, and require CAFile to be an explicit PEM regular file path (never "system").
// Zero timeout fields select platform defaults. Application and worker pools
// default to 75 ms for LockTimeoutMillis and 250 ms for StatementTimeoutMillis.
// Migration pools default to 1000 ms and 5000 ms, respectively. Out-of-range
// timeouts wrap ErrConfig and identify the invalid field.
// The write timeouts apply to Write on connections borrowed from runtime pools.
// Transact uses the pool's session timeouts.
type Config struct {
	Address                     string `json:"Address" yaml:"Address"`
	Database                    string `json:"Database" yaml:"Database"`
	User                        string `json:"User" yaml:"User"`
	PasswordFile                string `json:"PasswordFile" yaml:"PasswordFile"`
	CAFile                      string `json:"CAFile" yaml:"CAFile"`
	MaxConns                    int32  `json:"MaxConns" yaml:"MaxConns"`
	ConnectTimeoutMillis        int    `json:"ConnectTimeoutMillis,omitzero" yaml:"ConnectTimeoutMillis,omitempty"`
	LockTimeoutMillis           int    `json:"LockTimeoutMillis,omitzero" yaml:"LockTimeoutMillis,omitempty"`
	StatementTimeoutMillis      int    `json:"StatementTimeoutMillis,omitzero" yaml:"StatementTimeoutMillis,omitempty"`
	IdleInTxTimeoutMillis       int    `json:"IdleInTxTimeoutMillis,omitzero" yaml:"IdleInTxTimeoutMillis,omitempty"`
	WriteLockTimeoutMillis      int    `json:"WriteLockTimeoutMillis,omitzero" yaml:"WriteLockTimeoutMillis,omitempty"`
	WriteStatementTimeoutMillis int    `json:"WriteStatementTimeoutMillis,omitzero" yaml:"WriteStatementTimeoutMillis,omitempty"`
}

const (
	maxPostgresBackends          = 1<<18 - 1
	defaultConnectTimeoutMillis  = 500
	defaultLockTimeoutMillis     = 75
	defaultStatementTimeoutMs    = 250
	defaultIdleInTxTimeoutMillis = 2000
	defaultWriteLockTimeoutMs    = 650
	defaultWriteStatementMs      = 750
	defaultMigrationLockMs       = 1000
	defaultMigrationStatementMs  = 5000
	maxConnectTimeoutMillis      = 60000
	maxLockTimeoutMillis         = 60000
	maxStatementTimeoutMillis    = 300000
	maxIdleInTxTimeoutMillis     = 300000
	writeTimeoutsKey             = "example.com/backend/internal/platform/postgres.writeTimeouts"
)

type writeTimeouts struct {
	lockMillis      int
	statementMillis int
}

type poolTimeouts struct {
	lockMillis      int
	statementMillis int
	idleInTxMillis  int
	write           writeTimeouts
}

var (
	ErrConfig         = errors.New("postgres_config")
	ErrTarget         = errors.New("postgres_target")
	ErrAcquireTimeout = errors.New("postgres acquire wait exceeded")
	ownerName         = regexp.MustCompile("^[a-z][a-z0-9]{0,30}$")
)

func resolveMillis(val, def, maxVal int) (int, bool) {
	if val == 0 {
		return def, true
	}
	if val < 0 || val > maxVal {
		return 0, false
	}
	return val, true
}

func resolveTimeouts(cfg Config, lockDefault, statementDefault int) (poolTimeouts, error) {
	lock, ok := resolveMillis(cfg.LockTimeoutMillis, lockDefault, maxLockTimeoutMillis)
	if !ok {
		return poolTimeouts{}, fmt.Errorf("LockTimeoutMillis (milliseconds): %w", ErrConfig)
	}
	stmt, ok := resolveMillis(cfg.StatementTimeoutMillis, statementDefault, maxStatementTimeoutMillis)
	if !ok {
		return poolTimeouts{}, fmt.Errorf("StatementTimeoutMillis (milliseconds): %w", ErrConfig)
	}
	idle, ok := resolveMillis(cfg.IdleInTxTimeoutMillis, defaultIdleInTxTimeoutMillis, maxIdleInTxTimeoutMillis)
	if !ok {
		return poolTimeouts{}, fmt.Errorf("IdleInTxTimeoutMillis (milliseconds): %w", ErrConfig)
	}
	writeLock, ok := resolveMillis(cfg.WriteLockTimeoutMillis, defaultWriteLockTimeoutMs, maxLockTimeoutMillis)
	if !ok {
		return poolTimeouts{}, fmt.Errorf("WriteLockTimeoutMillis (milliseconds): %w", ErrConfig)
	}
	writeStmt, ok := resolveMillis(cfg.WriteStatementTimeoutMillis, defaultWriteStatementMs, maxStatementTimeoutMillis)
	if !ok {
		return poolTimeouts{}, fmt.Errorf("WriteStatementTimeoutMillis (milliseconds): %w", ErrConfig)
	}
	return poolTimeouts{
		lockMillis:      lock,
		statementMillis: stmt,
		idleInTxMillis:  idle,
		write:           writeTimeouts{lockMillis: writeLock, statementMillis: writeStmt},
	}, nil
}

func formatPGMillis(ms int) string {
	if ms%1000 == 0 {
		return strconv.Itoa(ms/1000) + "s"
	}
	return strconv.Itoa(ms) + "ms"
}

// NewPool creates a lazy application pool. It can return before the database
// target is checked. Use Ping or Acquire to trigger the initial check.
// New connections may skip the check after its first success in the pool.
// Concurrent initial connections may each check the target.
func NewPool(ctx context.Context, owner string, cfg Config) (*pgxpool.Pool, error) {
	return runtimePool(ctx, owner, owner+"_app", cfg)
}

// NewWorkerPool creates a lazy worker pool. It can return before the database
// target is checked. Use Ping or Acquire to trigger the initial check.
// New connections may skip the check after its first success in the pool.
// Concurrent initial connections may each check the target.
func NewWorkerPool(ctx context.Context, owner string, cfg Config) (*pgxpool.Pool, error) {
	return runtimePool(ctx, owner, owner+"_worker", cfg)
}

func ClosePool(ctx context.Context, pool *pgxpool.Pool) error {
	if pool == nil {
		return nil
	}
	done := make(chan struct{})
	go func() {
		pool.Close()
		close(done)
	}()
	if ctx == nil {
		<-done
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type poolAcquireError struct {
	err error
}

func (e poolAcquireError) Error() string { return e.err.Error() }
func (e poolAcquireError) Unwrap() error { return e.err }

func acquire(ctx context.Context, pool *pgxpool.Pool, maxWait time.Duration) (*pgxpool.Conn, error) {
	if pool == nil {
		return nil, ErrTarget
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	wait, cancel := context.WithTimeoutCause(ctx, maxWait, ErrAcquireTimeout)
	defer cancel()
	if err := wait.Err(); err != nil {
		return nil, acquireError(ctx, wait)
	}
	conn, err := pool.Acquire(wait)
	if err != nil {
		if ctx.Err() != nil || wait.Err() != nil {
			return nil, acquireError(ctx, wait)
		}
		return nil, poolAcquireError{err: err}
	}
	if ctx.Err() != nil || wait.Err() != nil {
		conn.Release()
		return nil, acquireError(ctx, wait)
	}
	return conn, nil
}

func acquireError(ctx, wait context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if errors.Is(context.Cause(wait), ErrAcquireTimeout) {
		return ErrAcquireTimeout
	}
	return wait.Err()
}

func runtimePool(ctx context.Context, owner, login string, cfg Config) (*pgxpool.Pool, error) {
	timeouts, err := resolveTimeouts(cfg, defaultLockTimeoutMillis, defaultStatementTimeoutMs)
	if err != nil {
		return nil, err
	}
	poolCfg, err := connectionConfig(ctx, owner, login, cfg)
	if err != nil {
		return nil, err
	}
	params := poolCfg.ConnConfig.RuntimeParams
	params["lock_timeout"] = formatPGMillis(timeouts.lockMillis)
	params["statement_timeout"] = formatPGMillis(timeouts.statementMillis)
	params["idle_in_transaction_session_timeout"] = formatPGMillis(timeouts.idleInTxMillis)
	var verified atomic.Bool
	check := checkTarget(owner, login, false)
	poolCfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		conn.PgConn().CustomData()[writeTimeoutsKey] = timeouts.write
		if verified.Load() {
			return nil
		}
		if err := check(ctx, conn); err != nil {
			return err
		}
		verified.Store(true)
		return nil
	}
	return pgxpool.NewWithConfig(ctx, poolCfg)
}

// NewMigrationPool requires MaxConns to be 1 and validates the shared pool
// configuration. It applies the connect, lock, and statement timeouts.
func NewMigrationPool(ctx context.Context, owner string, cfg Config) (*pgxpool.Pool, error) {
	if cfg.MaxConns != 1 {
		return nil, ErrConfig
	}
	timeouts, err := resolveTimeouts(cfg, defaultMigrationLockMs, defaultMigrationStatementMs)
	if err != nil {
		return nil, err
	}
	pool, err := connectionConfig(ctx, owner, owner+"_migrator", cfg)
	if err != nil {
		return nil, err
	}
	params := pool.ConnConfig.RuntimeParams
	params["lock_timeout"] = formatPGMillis(timeouts.lockMillis)
	params["statement_timeout"] = formatPGMillis(timeouts.statementMillis)
	var opened atomic.Bool
	pool.BeforeConnect = func(context.Context, *pgx.ConnConfig) error {
		if opened.Load() {
			return ErrTarget
		}
		return nil
	}
	check := checkTarget(owner, owner+"_migrator", true)
	pool.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		if err := check(ctx, conn); err != nil {
			return err
		}
		opened.Store(true)
		return nil
	}
	return pgxpool.NewWithConfig(ctx, pool)
}

func connectionConfig(ctx context.Context, owner, user string, cfg Config) (*pgxpool.Config, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	connectMs, ok := resolveMillis(cfg.ConnectTimeoutMillis, defaultConnectTimeoutMillis, maxConnectTimeoutMillis)
	if !ok {
		return nil, fmt.Errorf("ConnectTimeoutMillis (milliseconds): %w", ErrConfig)
	}
	if !ownerName.MatchString(owner) || cfg.Database != owner || cfg.User != user ||
		cfg.MaxConns < 1 || cfg.MaxConns > maxPostgresBackends {
		return nil, ErrConfig
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		return nil, ErrConfig
	}
	host, port, err := endpoint.Target(cfg.Address)
	if err != nil {
		return nil, ErrConfig
	}
	for _, entry := range os.Environ() {
		if strings.HasPrefix(entry, "PG") {
			return nil, ErrConfig
		}
	}
	if cfg.CAFile == "system" {
		return nil, ErrConfig
	}
	roots, err := tlsroots.LoadFile(cfg.CAFile)
	if err != nil {
		return nil, ErrConfig
	}
	params := url.Values{
		"sslmode":      {"verify-full"},
		"sslcertmode":  {"disable"},
		"sslrootcert":  {""},
		"passfile":     {""},
		"require_auth": {"scram-sha-256"},
	}
	dsn := url.URL{
		Scheme:   "postgres",
		Host:     cfg.Address,
		User:     url.User(user),
		Path:     "/" + owner,
		RawQuery: params.Encode(),
	}
	pool, err := pgxpool.ParseConfig(dsn.String())
	if err != nil {
		return nil, ErrConfig
	}
	conn := pool.ConnConfig
	if conn.Host != host || conn.Port != port || conn.Database != owner || conn.User != user ||
		len(conn.Fallbacks) != 0 || conn.TLSConfig == nil || conn.TLSConfig.InsecureSkipVerify ||
		conn.TLSConfig.ServerName != conn.Host || conn.SSLCertMode != "disable" {
		return nil, ErrConfig
	}
	conn.TLSConfig.RootCAs = roots
	password, err := secretfile.Read(cfg.PasswordFile)
	if err != nil {
		return nil, ErrConfig
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	conn.Password = password
	conn.ConnectTimeout = time.Duration(connectMs) * time.Millisecond
	pool.MaxConns = cfg.MaxConns
	pool.MinConns = 0
	pool.MinIdleConns = 0
	return pool, nil
}

func checkTarget(database, user string, migrator bool) func(context.Context, *pgx.Conn) error {
	return func(parent context.Context, conn *pgx.Conn) error {
		ctx, cancel := context.WithTimeout(parent, 250*time.Millisecond)
		defer cancel()
		var ok bool
		err := conn.QueryRow(ctx, `SELECT current_database()::text = $1
			AND session_user::text = $2 AND current_user::text = $2
			AND current_setting('search_path') = 'app, pg_temp'
			AND current_schemas(false) = ARRAY['app']::name[]
			AND NOT pg_is_in_recovery() AND NOT current_setting('transaction_read_only')::boolean
			AND r.rolcanlogin AND NOT (r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolreplication OR r.rolbypassrls)
			AND NOT EXISTS (SELECT FROM pg_catalog.pg_auth_members m WHERE m.member = r.oid)
			AND d.datdba <> r.oid AND has_database_privilege(d.oid, 'CONNECT')
			AND ($3 OR NOT EXISTS (SELECT FROM pg_catalog.pg_shdepend dep
				WHERE dep.dbid = d.oid AND dep.refclassid = 'pg_catalog.pg_authid'::regclass
				AND dep.refobjid = r.oid AND dep.deptype = 'o'))
			AND NOT has_database_privilege(d.oid, 'CREATE,TEMPORARY')
			AND NOT EXISTS (SELECT FROM pg_catalog.pg_namespace n
				WHERE n.nspowner = r.oid OR (n.nspname NOT IN ('app', 'migrations') AND has_schema_privilege(n.oid, 'CREATE')))
			AND has_schema_privilege('app', 'USAGE')
			AND has_schema_privilege('app', 'CREATE') = $3
			AND has_schema_privilege('migrations', 'USAGE') = $3
			AND has_schema_privilege('migrations', 'CREATE') = $3
			FROM pg_catalog.pg_roles r
			JOIN pg_catalog.pg_database d ON d.datname = current_database()
			WHERE r.rolname = session_user`, database, user, migrator).Scan(&ok)
		if err != nil || !ok {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return ErrTarget
		}
		return nil
	}
}
