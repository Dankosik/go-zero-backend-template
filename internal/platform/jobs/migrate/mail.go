package migrate

import (
	"context"
	"database/sql"
	"slices"
	"strings"

	"example.com/backend/internal/platform/postgres/migrate"
)

const mailObjects = `WITH expected_tables (relname, cols, pk_def) AS (VALUES
	(
		'mail_deliveries',
		ARRAY[
			'delivery_id uuid NOT NULL',
			'delivery_key text NOT NULL',
			'source_kind text NOT NULL',
			'source_id uuid NOT NULL',
			'template_name text NOT NULL',
			'template_version bigint NOT NULL',
			'send_by timestamp with time zone NOT NULL',
			$$status text NOT NULL DEFAULT 'pending'::text$$,
			'dedupe_scope text',
			'request_sha256 bytea',
			'active_attempt_id uuid',
			'attempt_count bigint NOT NULL DEFAULT 0',
			'first_attempted_at timestamp with time zone',
			'last_attempted_at timestamp with time zone',
			'uncertain_since timestamp with time zone',
			'provider_name text',
			'provider_message_id text',
			'provider_replayed boolean',
			'cancel_reason text',
			'last_error_code text',
			'river_job_id bigint',
			'created_at timestamp with time zone NOT NULL DEFAULT now()',
			'accepted_at timestamp with time zone',
			'finalized_at timestamp with time zone'
		],
		'PRIMARY KEY (delivery_id)'
	),
	(
		'mail_delivery_recovery',
		ARRAY[
			'decision_id uuid NOT NULL',
			'delivery_id uuid NOT NULL',
			'river_job_id bigint',
			'action text NOT NULL',
			'actor text NOT NULL',
			'reason text NOT NULL',
			$$dependent_outcome text NOT NULL DEFAULT ''::text$$,
			$$evidence_ref text NOT NULL DEFAULT ''::text$$,
			'risk_acknowledged boolean NOT NULL DEFAULT false',
			'prior_status text NOT NULL',
			'prior_job_state text NOT NULL',
			'prior_attempt_count bigint NOT NULL',
			'prior_job_attempt bigint NOT NULL',
			'provider_name text',
			'provider_message_id text',
			$$verification_mode text NOT NULL DEFAULT 'none'::text$$,
			'replacement_delivery_id uuid',
			'decided_at timestamp with time zone NOT NULL DEFAULT clock_timestamp()'
		],
		'PRIMARY KEY (decision_id)'
	)
), delivery_checks AS (
	SELECT COALESCE(array_agg(pg_get_constraintdef(oid)), ARRAY[]::text[]) AS defs
	FROM pg_catalog.pg_constraint
	WHERE conrelid = 'app.mail_deliveries'::regclass AND contype = 'c' AND convalidated AND NOT condeferrable
), recovery_checks AS (
	SELECT COALESCE(array_agg(pg_get_constraintdef(oid)), ARRAY[]::text[]) AS defs
	FROM pg_catalog.pg_constraint
	WHERE conrelid = 'app.mail_delivery_recovery'::regclass AND contype = 'c' AND convalidated AND NOT condeferrable
)
SELECT (
	SELECT count(*) = 2 AND bool_and(
		c.relkind = 'r' AND c.relpersistence = 'p' AND NOT c.relrowsecurity
		AND c.relowner = session_user::regrole
		AND NOT EXISTS (
			SELECT FROM pg_catalog.pg_constraint con
			WHERE con.conrelid = c.oid AND con.contype = 'n' AND NOT con.convalidated
		)
		AND (SELECT count(*) FROM pg_catalog.pg_index i
			WHERE i.indrelid = c.oid AND (i.indisunique OR i.indisexclusion)) = 2
		AND EXISTS (
			SELECT FROM pg_catalog.pg_constraint con
			WHERE con.conrelid = c.oid AND con.contype = 'p' AND con.convalidated AND NOT con.condeferrable
				AND pg_get_constraintdef(con.oid) = e.pk_def
		)
		AND (
			SELECT count(*) = cardinality(e.cols) AND array_agg(
				a.attname || ' ' || pg_catalog.format_type(a.atttypid, a.atttypmod)
				|| CASE WHEN a.attnotnull THEN ' NOT NULL' ELSE '' END
				|| COALESCE(' DEFAULT ' || pg_get_expr(d.adbin, d.adrelid), '')
			) @> e.cols
			AND bool_and(a.attgenerated = '' AND a.attidentity = '')
			FROM pg_catalog.pg_attribute a
			LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
			WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
		)
	)
	FROM expected_tables e
	JOIN pg_catalog.pg_class c ON c.relnamespace = 'app'::regnamespace AND c.relname = e.relname
)
AND EXISTS (
	SELECT FROM pg_catalog.pg_constraint
	WHERE conrelid = 'app.mail_deliveries'::regclass AND contype = 'u' AND convalidated AND NOT condeferrable
		AND pg_get_constraintdef(oid) = 'UNIQUE (delivery_key)'
)
AND (
	SELECT count(*) = 2 AND array_agg(src.attname ORDER BY src.attname COLLATE "C") = ARRAY['delivery_id', 'replacement_delivery_id']::name[]
	FROM pg_catalog.pg_constraint con
	JOIN pg_catalog.pg_attribute src ON src.attrelid = con.conrelid AND src.attnum = con.conkey[1]
	JOIN pg_catalog.pg_attribute dst ON dst.attrelid = con.confrelid AND dst.attnum = con.confkey[1]
	WHERE con.conrelid = 'app.mail_delivery_recovery'::regclass
		AND con.contype = 'f' AND con.convalidated AND NOT con.condeferrable
		AND con.confrelid = 'app.mail_deliveries'::regclass
		AND array_length(con.conkey, 1) = 1 AND array_length(con.confkey, 1) = 1
		AND dst.attname = 'delivery_id'
)
AND (SELECT defs FROM delivery_checks) @> ARRAY[
	$$CHECK (((active_attempt_id IS NULL) OR (active_attempt_id <> '00000000-0000-0000-0000-000000000000'::uuid)))$$,
	$$CHECK (((cancel_reason IS NULL) OR (cancel_reason <> ''::text)))$$,
	$$CHECK (((dedupe_scope IS NULL) OR ((dedupe_scope <> ''::text) AND (char_length(dedupe_scope) <= 512))))$$,
	$$CHECK (((delivery_key <> ''::text) AND (char_length(delivery_key) <= 256)))$$,
	$$CHECK (((last_error_code IS NULL) OR (last_error_code <> ''::text)))$$,
	$$CHECK (((provider_message_id IS NULL) OR (provider_message_id <> ''::text)))$$,
	$$CHECK (((provider_name IS NULL) OR (provider_name <> ''::text)))$$,
	'CHECK (((request_sha256 IS NULL) OR (octet_length(request_sha256) = 32)))',
	$$CHECK (((status <> 'accepted'::text) OR ((provider_message_id IS NOT NULL) AND (accepted_at IS NOT NULL) AND (finalized_at IS NOT NULL))))$$,
	$$CHECK (((status <> 'cancelled'::text) OR ((cancel_reason IS NOT NULL) AND (finalized_at IS NOT NULL) AND (uncertain_since IS NULL))))$$,
	$$CHECK (((status <> 'dispatching'::text) OR (request_sha256 IS NOT NULL)))$$,
	$$CHECK (((status <> 'failed_permanent'::text) OR ((last_error_code IS NOT NULL) AND (finalized_at IS NOT NULL) AND (uncertain_since IS NULL))))$$,
	$$CHECK (((status <> 'needs_reconciliation'::text) OR ((last_error_code IS NOT NULL) AND (finalized_at IS NOT NULL) AND (uncertain_since IS NOT NULL))))$$,
	$$CHECK (((status <> 'pending'::text) OR ((attempt_count = 0) AND (uncertain_since IS NULL))))$$,
	$$CHECK (((status <> 'retryable'::text) OR (uncertain_since IS NULL)))$$,
	$$CHECK (((status <> 'uncertain'::text) OR (uncertain_since IS NOT NULL)))$$,
	$$CHECK (((status = 'dispatching'::text) = (active_attempt_id IS NOT NULL)))$$,
	'CHECK ((attempt_count >= 0))',
	$$CHECK ((delivery_id <> '00000000-0000-0000-0000-000000000000'::uuid))$$,
	$$CHECK ((source_id <> '00000000-0000-0000-0000-000000000000'::uuid))$$,
	$$CHECK ((source_kind <> ''::text))$$,
	$$CHECK ((status = ANY (ARRAY['pending'::text, 'dispatching'::text, 'retryable'::text, 'uncertain'::text, 'accepted'::text, 'cancelled'::text, 'failed_permanent'::text, 'needs_reconciliation'::text])))$$,
	$$CHECK ((template_name <> ''::text))$$,
	'CHECK ((template_version > 0))'
]
AND (SELECT defs FROM recovery_checks) @> ARRAY[
	$$CHECK (((action <> 'confirm_accepted'::text) OR ((provider_name IS NOT NULL) AND (provider_message_id IS NOT NULL) AND (verification_mode <> 'none'::text))))$$,
	$$CHECK (((action <> 'reissue'::text) OR (prior_status <> ALL (ARRAY['uncertain'::text, 'dispatching'::text, 'needs_reconciliation'::text])) OR risk_acknowledged))$$,
	$$CHECK (((action <> 'reissue'::text) OR (replacement_delivery_id IS NOT NULL)))$$,
	$$CHECK (((action <> ALL (ARRAY['dispose'::text, 'reissue'::text])) OR (btrim(dependent_outcome) <> ''::text)))$$,
	$$CHECK (((btrim(actor) <> ''::text) AND (char_length(actor) <= 128)))$$,
	$$CHECK (((btrim(reason) <> ''::text) AND (char_length(reason) <= 512)))$$,
	$$CHECK (((provider_message_id IS NULL) OR (provider_message_id <> ''::text)))$$,
	$$CHECK (((provider_name IS NULL) OR (provider_name <> ''::text)))$$,
	$$CHECK ((action = ANY (ARRAY['retry'::text, 'retry_idempotent'::text, 'confirm_accepted'::text, 'dispose'::text, 'reissue'::text])))$$,
	'CHECK ((char_length(dependent_outcome) <= 512))',
	'CHECK ((char_length(evidence_ref) <= 256))',
	$$CHECK ((decision_id <> '00000000-0000-0000-0000-000000000000'::uuid))$$,
	'CHECK ((prior_attempt_count >= 0))',
	'CHECK ((prior_job_attempt >= 0))',
	$$CHECK ((prior_job_state = ANY (ARRAY['available'::text, 'cancelled'::text, 'completed'::text, 'discarded'::text, 'pending'::text, 'retryable'::text, 'running'::text, 'scheduled'::text, 'missing'::text])))$$,
	$$CHECK ((prior_status = ANY (ARRAY['pending'::text, 'dispatching'::text, 'retryable'::text, 'uncertain'::text, 'accepted'::text, 'cancelled'::text, 'failed_permanent'::text, 'needs_reconciliation'::text])))$$,
	$$CHECK ((verification_mode = ANY (ARRAY['none'::text, 'provider_retrieved'::text, 'operator_asserted'::text])))$$
]
AND EXISTS (
	SELECT FROM pg_catalog.pg_index i
	WHERE i.indexrelid = to_regclass('app.mail_deliveries_open_idx')
		AND i.indrelid = 'app.mail_deliveries'::regclass
		AND NOT i.indisunique AND i.indisvalid AND i.indisready AND i.indislive
		AND i.indnkeyatts = 1 AND pg_get_indexdef(i.indexrelid, 1, true) = 'created_at'
		AND pg_get_expr(i.indpred, i.indrelid) = $$(status <> ALL (ARRAY['accepted'::text, 'cancelled'::text]))$$
)
AND EXISTS (
	SELECT FROM pg_catalog.pg_index i
	WHERE i.indexrelid = to_regclass('app.mail_deliveries_source_idx')
		AND i.indrelid = 'app.mail_deliveries'::regclass
		AND NOT i.indisunique AND i.indisvalid AND i.indisready AND i.indislive
		AND i.indnkeyatts = 3 AND i.indpred IS NULL
		AND pg_get_indexdef(i.indexrelid, 1, true) = 'source_kind'
		AND pg_get_indexdef(i.indexrelid, 2, true) = 'source_id'
		AND pg_get_indexdef(i.indexrelid, 3, true) = 'created_at'
)
AND EXISTS (
	SELECT FROM pg_catalog.pg_index i
	WHERE i.indexrelid = to_regclass('app.mail_delivery_recovery_delivery_idx')
		AND i.indrelid = 'app.mail_delivery_recovery'::regclass
		AND NOT i.indisunique AND i.indisvalid AND i.indisready AND i.indislive
		AND i.indnkeyatts = 2 AND i.indpred IS NULL
		AND pg_get_indexdef(i.indexrelid, 1, true) = 'delivery_id'
		AND pg_get_indexdef(i.indexrelid, 2, true) = 'decided_at'
)
AND EXISTS (
	SELECT FROM pg_catalog.pg_index i
	WHERE i.indexrelid = to_regclass('app.mail_delivery_recovery_closed_once')
		AND i.indrelid = 'app.mail_delivery_recovery'::regclass
		AND i.indisunique AND i.indisvalid AND i.indisready AND i.indislive
		AND i.indnkeyatts = 1 AND pg_get_indexdef(i.indexrelid, 1, true) = 'delivery_id'
		AND pg_get_expr(i.indpred, i.indrelid) = $$(action = ANY (ARRAY['dispose'::text, 'reissue'::text]))$$
)`

const mailGrants = `WITH objects AS (
	SELECT oid, relname, relacl FROM pg_catalog.pg_class
	WHERE relnamespace = 'app'::regnamespace
		AND relname IN ('mail_deliveries', 'mail_delivery_recovery')
), grants (object_name, field, acl) AS (
	SELECT relname, '', relacl FROM objects
	UNION ALL SELECT relname, attname, attacl FROM objects
		JOIN pg_catalog.pg_attribute ON attrelid = objects.oid
), actual AS (
	SELECT a.grantee, g.object_name::text, g.field::text, a.privilege_type, a.is_grantable
	FROM grants g, aclexplode(g.acl) a WHERE a.grantee <> session_user::regrole
), privileges (worker_only, object_name, privilege_type, fields) AS (VALUES
	(false, 'mail_deliveries', 'INSERT', 'delivery_id delivery_key source_kind source_id template_name template_version send_by'),
	(true, 'mail_deliveries', 'SELECT', ''),
	(true, 'mail_deliveries', 'UPDATE', 'status dedupe_scope request_sha256 active_attempt_id attempt_count first_attempted_at last_attempted_at uncertain_since provider_name provider_message_id provider_replayed cancel_reason last_error_code river_job_id accepted_at finalized_at'),
	(true, 'mail_delivery_recovery', 'SELECT', ''),
	(true, 'mail_delivery_recovery', 'INSERT', '')
), expected AS (
	SELECT (current_database() || '_' || suffix)::regrole::oid, object_name,
		unnest(CASE WHEN fields = '' THEN ARRAY[''] ELSE string_to_array(fields, ' ') END),
		privilege_type, false
	FROM privileges, unnest(string_to_array($1, ',')) suffix
	WHERE (NOT worker_only AND suffix = 'app') OR suffix = 'worker'
)
SELECT EXISTS (SELECT FROM expected WHERE object_name = 'mail_delivery_recovery')
AND NOT EXISTS (
	(TABLE expected EXCEPT TABLE actual) UNION ALL (TABLE actual EXCEPT TABLE expected)
)`

func (River) VerifyPostconditions(ctx context.Context, tx *sql.Tx, p migrate.Profile) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if tx == nil || (!slices.Equal(p.Roles, []string{"worker"}) && !slices.Equal(p.Roles, []string{"app", "worker"})) {
		return migrate.ErrPostconditions
	}
	var hasDeliveries, hasRecovery bool
	err := tx.QueryRowContext(ctx, `SELECT
		to_regclass('app.mail_deliveries') IS NOT NULL,
		to_regclass('app.mail_delivery_recovery') IS NOT NULL`).Scan(&hasDeliveries, &hasRecovery)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return migrate.ErrPostconditions
	}
	if !hasDeliveries && !hasRecovery {
		return ctx.Err()
	}
	if !hasDeliveries || !hasRecovery {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return migrate.ErrPostconditions
	}
	var ok bool
	if err := tx.QueryRowContext(ctx, mailObjects).Scan(&ok); err != nil || !ok {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return migrate.ErrPostconditions
	}
	if err := tx.QueryRowContext(ctx, mailGrants, strings.Join(p.Roles, ",")).Scan(&ok); err != nil || !ok {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return migrate.ErrPostconditions
	}
	return ctx.Err()
}
