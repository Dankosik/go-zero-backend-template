package migrate

import (
	"cmp"
	"context"
	"database/sql"
	"log/slog"
	"runtime/debug"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivermigrate"

	"example.com/backend/internal/platform/postgres/migrate"
)

type River struct{}

func migrator(pool *pgxpool.Pool) (*rivermigrate.Migrator[pgx.Tx], error) {
	return rivermigrate.New(riverpgxv5.New(pool), &rivermigrate.Config{
		Line: "main", Schema: "app", Logger: slog.New(slog.DiscardHandler),
	})
}

func (River) Plan() (*migrate.RiverRelease, error) {
	const pinned = "v0.51.2"
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return nil, migrate.ErrBundle
	}
	modules := 0
	for _, dep := range info.Deps {
		switch dep.Path {
		case "github.com/riverqueue/river", "github.com/riverqueue/river/riverdriver/riverpgxv5":
			if dep.Version != pinned || dep.Replace != nil {
				return nil, migrate.ErrBundle
			}
			modules++
		}
	}
	m, err := migrator(nil)
	if err != nil || modules != 2 {
		return nil, migrate.ErrBundle
	}
	r := &migrate.RiverRelease{Line: "main", Module: pinned, Target: 8}
	for _, v := range m.AllVersions() {
		r.Files = append(r.Files, migrate.NewSource(int64(v.Version), v.Name, []byte(v.SQLUp)))
	}
	if len(r.Files) != r.Target {
		return nil, migrate.ErrBundle
	}
	return r, nil
}

func validRiverRoles(roles []string) bool {
	return slices.Equal(roles, []string{"worker"}) || slices.Equal(roles, []string{"app", "worker"})
}

func (River) Apply(ctx context.Context, pool *pgxpool.Pool, r *migrate.RiverRelease) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if pool == nil || r == nil || r.Target <= 0 {
		return migrate.ErrBundle
	}
	m, err := migrator(pool)
	if err != nil {
		return migrate.ErrBundle
	}
	_, err = m.Migrate(ctx, rivermigrate.DirectionUp, &rivermigrate.MigrateOpts{TargetVersion: r.Target})
	if err != nil {
		return err
	}
	res, err := m.Validate(ctx, &rivermigrate.ValidateOpts{TargetVersion: r.Target})
	if err != nil || !res.OK {
		return cmp.Or(ctx.Err(), migrate.ErrPostconditions)
	}
	return nil
}

const riverObjects = `SELECT
	(to_regclass('app.river_migration') IS NOT NULL) = ($1::int >= 1)
	AND (to_regclass('app.river_job') IS NOT NULL) = ($1 >= 2)
	AND (to_regclass('app.river_job_id_seq') IS NOT NULL) = ($1 >= 2)
	AND (to_regclass('app.river_leader') IS NOT NULL) = ($1 >= 2)
	AND (to_regtype('app.river_job_state') IS NOT NULL) = ($1 >= 2)
	AND (to_regprocedure('app.river_job_notify()') IS NOT NULL) = ($1 IN (2,3))
	AND (EXISTS (SELECT FROM pg_attribute WHERE attrelid = to_regclass('app.river_job') AND attname = 'tags' AND attnotnull)) = ($1 >= 3)
	AND (to_regclass('app.river_queue') IS NOT NULL) = ($1 >= 4)
	AND (EXISTS (SELECT FROM pg_enum WHERE enumtypid = to_regtype('app.river_job_state') AND enumlabel = 'pending')) = ($1 >= 4)
	AND (to_regclass('app.river_client') IS NOT NULL) = ($1 IN (5,6))
	AND (to_regclass('app.river_client_queue') IS NOT NULL) = ($1 IN (5,6))
	AND (to_regclass('app.river_job_kind_unique_key_idx') IS NOT NULL) = ($1 = 5)
	AND (EXISTS (SELECT FROM pg_attribute WHERE attrelid = to_regclass('app.river_migration') AND attname = 'line')) = ($1 >= 5)
	AND (to_regclass('app.river_job_unique_idx') IS NOT NULL) = ($1 >= 6)
	AND (to_regproc('app.river_job_state_in_bitmask') IS NOT NULL) = ($1 >= 6)
	AND (to_regclass('app.river_notification') IS NOT NULL) = ($1 >= 7)
	AND ($1 < 6 OR EXISTS (SELECT FROM pg_index
		WHERE indexrelid=to_regclass('app.river_job_unique_idx') AND indrelid=to_regclass('app.river_job')
			AND indisunique AND indnkeyatts=1 AND pg_get_indexdef(indexrelid,1,true)='unique_key'
			AND pg_get_expr(indpred,indrelid) LIKE '%river_job_state_in_bitmask(unique_states, state)%'))`

func (River) Verify(ctx context.Context, tx *sql.Tx, p migrate.Profile, complete bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if tx == nil || p.River == nil || p.River.Target <= 0 || !validRiverRoles(p.Roles) {
		return migrate.ErrHistory
	}
	var installed, admitted, granted bool
	err := tx.QueryRowContext(ctx, `SELECT to_regclass('app.river_migration') IS NOT NULL,
		count(*)>0, count(g.version_id)>0
		FROM migrations.release_file f LEFT JOIN migrations.goose_db_version g ON g.version_id=f.version
		WHERE f.name LIKE '%\_river.sql'`).Scan(&installed, &admitted, &granted)
	if err != nil || installed && !admitted {
		return cmp.Or(ctx.Err(), migrate.ErrHistory)
	}
	var version int
	var ok bool
	if installed {
		err := tx.QueryRowContext(ctx, `SELECT count(*),
			count(DISTINCT version) = count(*) AND min(version) = 1 AND max(version) = count(*)
			AND bool_and(coalesce(to_jsonb(m)->>'line','main') = $1)
			FROM app.river_migration m`, p.River.Line).Scan(&version, &ok)
		if err != nil || !ok || version == 0 || version > p.River.Target {
			return cmp.Or(ctx.Err(), migrate.ErrHistory)
		}
	}
	if err := tx.QueryRowContext(ctx, riverObjects, version).Scan(&ok); err != nil || !ok {
		return cmp.Or(ctx.Err(), migrate.ErrHistory)
	}
	if !complete && !granted {
		return nil
	}
	if version != p.River.Target {
		return migrate.ErrHistory
	}
	if err := tx.QueryRowContext(ctx, riverGrants, strings.Join(p.Roles, ",")).Scan(&ok); err != nil || !ok {
		return cmp.Or(ctx.Err(), migrate.ErrPostconditions)
	}
	return nil
}

const riverGrants = `WITH objects AS (
		SELECT oid, relname, relacl FROM pg_class WHERE relnamespace='app'::regnamespace AND starts_with(relname, 'river_')
	), grants (object_name, field, acl) AS (
		SELECT relname, '', relacl FROM objects
		UNION ALL SELECT relname, attname, attacl FROM objects JOIN pg_attribute ON attrelid=objects.oid
		UNION ALL SELECT proname, '', coalesce(proacl, acldefault('f', proowner)) FROM pg_proc
			WHERE pronamespace='app'::regnamespace AND starts_with(proname, 'river_')
	), actual AS (
		SELECT a.grantee, g.object_name::text, g.field::text, a.privilege_type, a.is_grantable
		FROM grants g, aclexplode(g.acl) a WHERE a.grantee <> session_user::regrole
	), privileges (worker_only, object_name, privilege_type, fields) AS (VALUES
		(false, 'river_job_id_seq', 'USAGE', ''),
		(false, 'river_job_state_in_bitmask', 'EXECUTE', ''),
		(false, 'river_job', 'SELECT', ''),
		(false, 'river_job', 'INSERT', 'id args created_at kind max_attempts metadata priority queue scheduled_at state tags unique_key unique_states'),
		(false, 'river_job', 'UPDATE', 'kind'),
		(true, 'river_job', 'UPDATE', 'attempt attempted_at attempted_by errors finalized_at max_attempts metadata scheduled_at state'),
		(true, 'river_job', 'DELETE', ''),
		(true, 'river_queue', 'SELECT', ''),
		(true, 'river_queue', 'INSERT', ''),
		(true, 'river_queue', 'UPDATE', 'updated_at'),
		(true, 'river_queue', 'DELETE', ''),
		(true, 'river_leader', 'SELECT', ''),
		(true, 'river_leader', 'INSERT', 'leader_id elected_at expires_at'),
		(true, 'river_leader', 'UPDATE', 'expires_at'),
		(true, 'river_leader', 'DELETE', '')
	), expected AS (
		SELECT (current_database() || '_' || suffix)::regrole::oid, object_name,
			unnest(CASE WHEN fields='' THEN ARRAY[''] ELSE string_to_array(fields, ' ') END), privilege_type, false
		FROM privileges, unnest(string_to_array($1, ',')) suffix WHERE NOT worker_only OR suffix='worker'
	)
	SELECT EXISTS (SELECT FROM expected WHERE object_name = 'river_leader')
	AND NOT EXISTS (
		(TABLE expected EXCEPT TABLE actual) UNION ALL (TABLE actual EXCEPT TABLE expected)
	)`
