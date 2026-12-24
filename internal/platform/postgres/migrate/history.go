package migrate

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/pressly/goose/v3/database"
	"github.com/pressly/goose/v3/lock"
)

const journalTable = "migrations.goose_db_version"

var (
	ErrHistory        = errors.New("migration_history")
	ErrPostconditions = errors.New("migration_postconditions")
	errSession        = errors.New("migration_session")
)

type releaseLock struct {
	lock.SessionLocker
	profile Profile
	river   RiverHook
	files   []Source
	release string
	indexes map[int64]string
}

func (g *releaseLock) begin(ctx context.Context, db *sql.DB) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	return errors.Join(g.SessionLock(ctx, conn), conn.Close())
}

func (g *releaseLock) end(ctx context.Context, db *sql.DB) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	conn, err := db.Conn(cleanup)
	if err != nil {
		return errSession
	}
	return errors.Join(g.SessionUnlock(cleanup, conn), conn.Close())
}

func failure(ctx context.Context, kind error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return kind
}

func (g *releaseLock) SessionLock(ctx context.Context, conn *sql.Conn) error {
	if err := g.SessionLocker.SessionLock(ctx, conn); err != nil {
		return failure(ctx, errSession)
	}
	if err := g.inspect(ctx, conn, false, nil); err != nil {
		return errors.Join(err, g.SessionUnlock(ctx, conn))
	}
	return nil
}

func (g *releaseLock) SessionUnlock(ctx context.Context, conn *sql.Conn) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	if err := g.SessionLocker.SessionUnlock(cleanup, conn); err != nil {
		return failure(cleanup, errSession)
	}
	return nil
}

func (g *releaseLock) verify(ctx context.Context, db *sql.DB, checkSQL []string) (err error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return failure(ctx, errSession)
	}
	defer func() {
		if conn.Close() != nil {
			err = errors.Join(err, errSession)
		}
	}()
	return g.inspect(ctx, conn, true, checkSQL)
}

func (g *releaseLock) inspect(ctx context.Context, conn *sql.Conn, complete bool, checkSQL []string) (err error) {
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: complete})
	if err != nil {
		return failure(ctx, errSession)
	}
	defer func() {
		if e := tx.Rollback(); e != nil && !errors.Is(e, sql.ErrTxDone) {
			err = errors.Join(err, errSession)
		}
	}()
	var journal, ledger, empty bool
	err = tx.QueryRowContext(ctx, `SELECT
		to_regclass('migrations.goose_db_version') IS NOT NULL,
		to_regclass('migrations.release_file') IS NOT NULL,
		NOT EXISTS (SELECT FROM pg_catalog.pg_depend
			WHERE refclassid = 'pg_catalog.pg_namespace'::regclass
			AND refobjid IN ('app'::regnamespace, 'migrations'::regnamespace))`).Scan(&journal, &ledger, &empty)
	if err != nil || journal != ledger || (!journal && (complete || !empty)) {
		return failure(ctx, ErrHistory)
	}
	if !ledger && !initializeHistory(ctx, tx) {
		return failure(ctx, ErrHistory)
	}
	if !privateHistory(ctx, tx, g.profile.Roles) {
		return failure(ctx, ErrHistory)
	}
	admitted, ok := g.prefix(ctx, tx, !ledger, complete)
	if !ok {
		return failure(ctx, ErrHistory)
	}
	if !validObjects(ctx, tx) {
		return failure(ctx, ErrPostconditions)
	}
	if g.profile.River != nil {
		if err := g.river.Verify(ctx, tx, g.profile, complete); err != nil {
			return failure(ctx, err)
		}
	}
	if complete {
		return g.verifyChecks(ctx, tx, checkSQL)
	}
	for _, file := range g.files[admitted:] {
		var inserted int64
		err = tx.QueryRowContext(ctx, `INSERT INTO migrations.release_file (version, name, sha256, release)
			VALUES ($1, $2, $3, $4) RETURNING version`, file.Version, file.Name, file.SHA256, g.release).Scan(&inserted)
		if err != nil || inserted != file.Version {
			return failure(ctx, ErrHistory)
		}
	}
	if tx.Commit() != nil {
		return failure(ctx, ErrHistory)
	}
	return nil
}

func (g *releaseLock) verifyChecks(ctx context.Context, tx *sql.Tx, checkSQL []string) error {
	if len(checkSQL) == 0 {
		if g.release != "local" {
			return failure(ctx, ErrPostconditions)
		}
		return ctx.Err()
	}
	if !verifyStandardTables(ctx, tx, g.profile) {
		return failure(ctx, ErrPostconditions)
	}
	if g.profile.River != nil {
		if err := g.river.VerifyPostconditions(ctx, tx, g.profile); err != nil {
			return failure(ctx, err)
		}
	}
	for _, query := range checkSQL {
		if !passes(ctx, tx, query) {
			return failure(ctx, ErrPostconditions)
		}
	}
	return ctx.Err()
}

func initializeHistory(ctx context.Context, tx *sql.Tx) bool {
	store, err := database.NewStore(database.DialectPostgres, journalTable)
	if err != nil || store.CreateVersionTable(ctx, tx) != nil ||
		store.Insert(ctx, tx, database.InsertRequest{Version: 0}) != nil {
		return false
	}
	_, err = tx.ExecContext(ctx, `CREATE TABLE migrations.release_file (
		version bigint PRIMARY KEY CHECK (version > 0),
		name text NOT NULL UNIQUE,
		sha256 text NOT NULL,
		release text NOT NULL
	);
	REVOKE ALL ON migrations.release_file FROM PUBLIC;
	REVOKE UPDATE, DELETE, TRUNCATE, TRIGGER, REFERENCES, MAINTAIN ON migrations.release_file FROM CURRENT_USER`)
	return err == nil
}

func privateHistory(ctx context.Context, tx *sql.Tx, roles []string) bool {
	var ok bool
	err := tx.QueryRowContext(ctx, `WITH runtime AS (
			SELECT r.oid FROM unnest(string_to_array($1, ',')) suffix
			JOIN pg_catalog.pg_roles r ON r.rolname = current_database() || '_' || suffix
			JOIN pg_catalog.pg_database d ON d.datname = current_database()
			WHERE r.rolcanlogin AND NOT (r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolreplication OR r.rolbypassrls)
				AND NOT EXISTS (SELECT FROM pg_catalog.pg_auth_members m WHERE m.member = r.oid)
				AND d.datdba <> r.oid AND NOT has_database_privilege(r.oid, d.oid, 'CREATE,TEMPORARY')
				AND NOT EXISTS (SELECT FROM pg_catalog.pg_shdepend dep
					WHERE dep.dbid = d.oid AND dep.refclassid = 'pg_catalog.pg_authid'::regclass
						AND dep.refobjid = r.oid AND dep.deptype = 'o')
				AND has_schema_privilege(r.oid, 'app', 'USAGE')
				AND NOT has_schema_privilege(r.oid, 'migrations', 'USAGE,CREATE')
				AND NOT EXISTS (SELECT FROM pg_catalog.pg_namespace n WHERE has_schema_privilege(r.oid, n.oid, 'CREATE'))
		)
		SELECT (SELECT count(*) FROM runtime) = $2
		AND NOT EXISTS (SELECT FROM pg_catalog.pg_namespace n, aclexplode(n.nspacl) a
			WHERE n.nspname IN ('app', 'migrations') AND a.grantee NOT IN (n.nspowner, session_user::regrole)
				AND (n.nspname = 'migrations' OR a.grantee NOT IN (SELECT oid FROM runtime) OR a.is_grantable))
		AND EXISTS (SELECT FROM pg_catalog.pg_default_acl
			WHERE defaclrole = session_user::regrole AND defaclnamespace = 0 AND defaclobjtype = 'f')
		AND NOT EXISTS (SELECT FROM pg_catalog.pg_default_acl d, aclexplode(d.defaclacl) a
			WHERE d.defaclrole = session_user::regrole AND a.grantee <> d.defaclrole
				AND d.defaclnamespace IN (0, 'app'::regnamespace, 'migrations'::regnamespace))
		AND NOT has_table_privilege('migrations.release_file', 'UPDATE,DELETE,TRUNCATE')
		AND NOT EXISTS (SELECT FROM pg_catalog.pg_class c
			WHERE c.relnamespace = 'migrations'::regnamespace
			AND (pg_get_userbyid(c.relowner) <> session_user
				OR (c.relname IN ('goose_db_version', 'release_file')
					AND (c.relkind <> 'r' OR c.relpersistence <> 'p' OR c.relrowsecurity))
				OR EXISTS (SELECT FROM aclexplode(c.relacl) a WHERE a.grantee <> c.relowner)
				OR EXISTS (SELECT FROM pg_catalog.pg_attribute col, aclexplode(col.attacl) a
					WHERE col.attrelid = c.oid AND a.grantee <> c.relowner)))`, strings.Join(roles, ","), len(roles)).Scan(&ok)
	return err == nil && ok
}

func (g *releaseLock) prefix(ctx context.Context, tx *sql.Tx, fresh, complete bool) (int, bool) {
	lastOtherRelease := -1
	admitted, ok := readRows(ctx, tx, `SELECT version, name, sha256, release
		FROM migrations.release_file ORDER BY version`, func(i int, row *sql.Rows) bool {
		var file Source
		var release string
		if row.Scan(&file.Version, &file.Name, &file.SHA256, &release) != nil {
			return false
		}
		if !complete && release != g.release {
			lastOtherRelease = i
		}
		return i < len(g.files) && file == g.files[i] && (release == "local" || digestName.MatchString(release))
	})
	if !ok || (admitted == 0 && !fresh) || (complete && admitted != len(g.files)) {
		return 0, false
	}
	count, ok := readRows(ctx, tx, `SELECT version_id, is_applied
		FROM migrations.goose_db_version ORDER BY id`, func(i int, row *sql.Rows) bool {
		var version int64
		var applied bool
		if row.Scan(&version, &applied) != nil || !applied || i > admitted {
			return false
		}
		if i == 0 {
			return version == 0
		}
		return version == g.files[i-1].Version
	})
	if !ok || count == 0 || (complete && count != admitted+1) {
		return 0, false
	}
	if lastOtherRelease >= count-1 {
		return 0, false
	}
	if g.profile.River == nil && !passes(ctx, tx, "SELECT to_regclass('app.river_migration') IS NULL") {
		return 0, false
	}
	for _, file := range g.files[count-1:] {
		if index, exists := g.indexes[file.Version]; exists {
			var absent bool
			err := tx.QueryRowContext(ctx, `SELECT to_regclass($1) IS NULL`, index).Scan(&absent)
			if err != nil || !absent {
				return 0, false
			}
		}
	}
	return admitted, true
}

func readRows(ctx context.Context, tx *sql.Tx, query string, valid func(int, *sql.Rows) bool) (int, bool) {
	rows, err := tx.QueryContext(ctx, query)
	if err != nil {
		return 0, false
	}
	defer func() { _ = rows.Close() }()
	count, ok := 0, true
	for rows.Next() {
		if !valid(count, rows) {
			ok = false
		}
		count++
	}
	extra := rows.NextResultSet()
	return count, rows.Close() == nil && rows.Err() == nil && !extra && ok
}

func validObjects(ctx context.Context, tx *sql.Tx) bool {
	var ok bool
	err := tx.QueryRowContext(ctx, `WITH objects (namespace, owner) AS (
			SELECT relnamespace, relowner FROM pg_catalog.pg_class
			UNION ALL SELECT pronamespace, proowner FROM pg_catalog.pg_proc
			UNION ALL SELECT typnamespace, typowner FROM pg_catalog.pg_type
		)
		SELECT NOT EXISTS (SELECT FROM objects
			WHERE namespace IN ('app'::regnamespace, 'migrations'::regnamespace)
			AND pg_get_userbyid(owner) <> session_user)
		AND NOT EXISTS (SELECT FROM pg_catalog.pg_index i
			JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid
			WHERE c.relnamespace = 'app'::regnamespace
			AND NOT (i.indisvalid AND i.indisready AND i.indislive))`).Scan(&ok)
	return err == nil && ok
}

func passes(ctx context.Context, tx *sql.Tx, checkSQL string) bool {
	count, ok := readRows(ctx, tx, checkSQL, func(_ int, row *sql.Rows) bool {
		var value any
		return row.Scan(&value) == nil && value == true
	})
	return ok && count == 1
}
