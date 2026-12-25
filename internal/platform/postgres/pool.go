package postgres

import (
	"context"
	"errors"
	"net/url"
	"os"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/endpoint"
	"example.com/backend/internal/platform/secretfile"
	"example.com/backend/internal/platform/tlsroots"
)

type Config struct {
	Address      string `json:"Address" yaml:"Address"`
	Database     string `json:"Database" yaml:"Database"`
	User         string `json:"User" yaml:"User"`
	PasswordFile string `json:"PasswordFile" yaml:"PasswordFile"`
	CAFile       string `json:"CAFile" yaml:"CAFile"`
	MaxConns     int32  `json:"MaxConns" yaml:"MaxConns"`
}

const maxPostgresBackends = 1<<18 - 1

var (
	ErrConfig         = errors.New("postgres_config")
	ErrTarget         = errors.New("postgres_target")
	ErrAcquireTimeout = errors.New("postgres acquire wait exceeded")
	ownerName         = regexp.MustCompile("^[a-z][a-z0-9]{0,30}$")
)

func NewPool(ctx context.Context, owner string, cfg Config) (*pgxpool.Pool, error) {
	return runtimePool(ctx, owner, owner+"_app", cfg)
}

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

func Acquire(ctx context.Context, pool *pgxpool.Pool, maxWait time.Duration) (*pgxpool.Conn, error) {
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
	pool, err := connectionConfig(ctx, owner, login, cfg)
	if err != nil {
		return nil, err
	}
	params := pool.ConnConfig.RuntimeParams
	params["lock_timeout"] = "75ms"
	params["statement_timeout"] = "250ms"
	params["idle_in_transaction_session_timeout"] = "2s"
	pool.AfterConnect = checkTarget(owner, login, false)
	return pgxpool.NewWithConfig(ctx, pool)
}

func NewMigrationPool(ctx context.Context, owner string, cfg Config) (*pgxpool.Pool, error) {
	if cfg.MaxConns != 1 {
		return nil, ErrConfig
	}
	pool, err := connectionConfig(ctx, owner, owner+"_migrator", cfg)
	if err != nil {
		return nil, err
	}
	params := pool.ConnConfig.RuntimeParams
	params["lock_timeout"] = "1s"
	params["statement_timeout"] = "5s"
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
	if _, ok := ctx.Deadline(); !ok || !ownerName.MatchString(owner) || cfg.Database != owner || cfg.User != user ||
		cfg.MaxConns < 1 || cfg.MaxConns > maxPostgresBackends {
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
	if conn.TLSConfig.RootCAs == nil {
		return nil, ErrConfig
	}
	password, err := secretfile.Read(cfg.PasswordFile)
	if err != nil {
		return nil, ErrConfig
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	conn.Password = password
	conn.ConnectTimeout = 500 * time.Millisecond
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
