package migrate

import (
	"context"
	"database/sql"
	"strings"
)

const receiptSchema = `WITH tbl AS (
	SELECT oid, relkind, relpersistence, relrowsecurity, relowner, relacl
	FROM pg_catalog.pg_class
	WHERE oid = 'app.request_receipt'::regclass
), cols (attname, coltype) AS (VALUES
	('tenant_id', 'uuid'),
	('principal_id', 'uuid'),
	('operation', 'text'),
	('idempotency_key', 'uuid'),
	('comparison_version', 'bigint'),
	('intent', 'jsonb'),
	('response_version', 'bigint'),
	('http_status', 'bigint'),
	('response', 'jsonb'),
	('accepted_at', 'timestamp with time zone')
), grants (field, acl) AS (
	SELECT '', relacl FROM tbl
	UNION ALL SELECT attname, attacl FROM tbl JOIN pg_catalog.pg_attribute ON attrelid = tbl.oid
), actual AS (
	SELECT a.grantee, g.field::text, a.privilege_type, a.is_grantable
	FROM grants g, aclexplode(g.acl) a
	WHERE a.grantee <> session_user::regrole
), expected AS (
	SELECT (current_database() || '_' || suffix)::regrole::oid, ''::text, priv, false
	FROM unnest(string_to_array($1, ',')) suffix,
		unnest(ARRAY['SELECT', 'INSERT']) priv
	WHERE suffix = 'app'
), checks AS (
	SELECT array_agg(pg_get_constraintdef(con.oid)) AS defs
	FROM tbl
	JOIN pg_catalog.pg_constraint con ON con.conrelid = tbl.oid
	WHERE con.contype = 'c' AND con.convalidated AND NOT con.condeferrable
)
SELECT EXISTS (
		SELECT FROM tbl
		WHERE relkind = 'r' AND relpersistence = 'p' AND NOT relrowsecurity
			AND relowner = session_user::regrole
	)
	AND NOT EXISTS (
		SELECT FROM tbl
		JOIN pg_catalog.pg_constraint con ON con.conrelid = tbl.oid
		WHERE con.contype = 'n' AND NOT con.convalidated
	)
	AND EXISTS (SELECT FROM expected)
	AND NOT EXISTS (
		(TABLE expected EXCEPT TABLE actual) UNION ALL (TABLE actual EXCEPT TABLE expected)
	)
	AND EXISTS (
		SELECT FROM tbl
		JOIN pg_catalog.pg_constraint con ON con.conrelid = tbl.oid
		WHERE con.contype = 'p' AND con.convalidated AND NOT con.condeferrable
			AND pg_get_constraintdef(con.oid) = 'PRIMARY KEY (tenant_id, principal_id, operation, idempotency_key)'
	)
	AND (SELECT count(*) FROM tbl JOIN pg_catalog.pg_index i ON i.indrelid = tbl.oid
		WHERE i.indisunique OR i.indisexclusion) = 1
	AND (
		SELECT count(*) = 10 AND bool_and(
			a.attnotnull
			AND a.attgenerated = '' AND a.attidentity = ''
			AND pg_catalog.format_type(a.atttypid, a.atttypmod) = e.coltype
			AND CASE e.attname
				WHEN 'accepted_at' THEN pg_get_expr(d.adbin, d.adrelid) IS NOT DISTINCT FROM 'clock_timestamp()'
				ELSE true
			END
		)
		FROM cols e
		JOIN tbl ON true
		JOIN pg_catalog.pg_attribute a ON a.attrelid = tbl.oid AND a.attname = e.attname AND a.attnum > 0 AND NOT a.attisdropped
		LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
	)
	AND NOT EXISTS (
		SELECT FROM tbl
		JOIN pg_catalog.pg_attribute a ON a.attrelid = tbl.oid
		WHERE a.attnum > 0 AND NOT a.attisdropped
			AND a.attname NOT IN (SELECT attname FROM cols)
			AND a.attnotnull AND NOT a.atthasdef AND a.attgenerated = '' AND a.attidentity = ''
	)
	AND COALESCE((SELECT defs FROM checks), ARRAY[]::text[]) @> ARRAY[
		'CHECK ((comparison_version > 0))',
		$$CHECK ((idempotency_key <> '00000000-0000-0000-0000-000000000000'::uuid))$$,
		$$CHECK ((operation <> ''::text))$$,
		'CHECK ((response_version > 0))'
	]
	AND EXISTS (
		SELECT FROM tbl
		JOIN pg_catalog.pg_attribute a ON a.attrelid = tbl.oid AND a.attname = 'http_status' AND a.attnum > 0 AND NOT a.attisdropped
		JOIN pg_catalog.pg_constraint con ON con.conrelid = tbl.oid
		WHERE con.contype = 'c' AND con.convalidated AND NOT con.condeferrable
			AND a.attnum = ANY(con.conkey)
	)`

func verifyStandardTables(ctx context.Context, tx *sql.Tx, p Profile) bool {
	if p.River == nil {
		var hasMail bool
		err := tx.QueryRowContext(ctx, `SELECT
			to_regclass('app.mail_deliveries') IS NOT NULL
			OR to_regclass('app.mail_delivery_recovery') IS NOT NULL`).Scan(&hasMail)
		if err != nil || hasMail {
			return false
		}
	}
	var hasReceipt bool
	if err := tx.QueryRowContext(ctx, `SELECT to_regclass('app.request_receipt') IS NOT NULL`).Scan(&hasReceipt); err != nil {
		return false
	}
	if !hasReceipt {
		return true
	}
	var ok bool
	if err := tx.QueryRowContext(ctx, receiptSchema, strings.Join(p.Roles, ",")).Scan(&ok); err != nil || !ok {
		return false
	}
	return true
}
