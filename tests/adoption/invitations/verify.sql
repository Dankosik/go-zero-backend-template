WITH expected (relation, columns, key_columns, table_grants) AS (
    VALUES
        ('app.team_members'::regclass,
         ARRAY['team_id uuid', 'account_id uuid', 'active boolean', 'can_invite boolean', 'can_read_invitations boolean', 'lock_anchor boolean'],
         'PRIMARY KEY (team_id, account_id)', ARRAY[]::text[]),
        ('app.invitation_accounts'::regclass,
         ARRAY['issuer text', 'subject text', 'account_id uuid'],
         'PRIMARY KEY (issuer, subject)', ARRAY['SELECT']),
        ('app.invitations'::regclass,
         ARRAY['team_id uuid', 'id uuid', 'created_by uuid', 'access_revoked boolean', 'email text'],
         'PRIMARY KEY (id)', ARRAY[]::text[]),
        ('app.request_receipt'::regclass,
         ARRAY['tenant_id uuid', 'principal_id uuid', 'operation text', 'idempotency_key uuid', 'comparison_version bigint',
               'intent jsonb', 'response_version bigint', 'http_status bigint', 'response jsonb', 'accepted_at timestamp with time zone'],
         'PRIMARY KEY (tenant_id, principal_id, operation, idempotency_key)', ARRAY['INSERT','SELECT'])
)
SELECT count(*) = 4 AND bool_and(
    c.relkind = 'r' AND c.relpersistence = 'p' AND NOT c.relrowsecurity
    AND c.relowner = 'invitations_migrator'::regrole
    AND NOT EXISTS (
        SELECT FROM aclexplode(c.relacl)
        WHERE grantee <> c.relowner AND (grantee <> 'invitations_app'::regrole OR is_grantable)
    )
    AND ARRAY(
        SELECT privilege_type FROM aclexplode(c.relacl)
        WHERE grantee = 'invitations_app'::regrole ORDER BY privilege_type
    ) = e.table_grants
    AND EXISTS (
        SELECT FROM pg_catalog.pg_constraint
        WHERE conrelid = c.oid AND contype = 'p' AND pg_get_constraintdef(oid) = e.key_columns
    )
    AND (SELECT count(*) FROM pg_catalog.pg_index WHERE indrelid = c.oid AND indisunique) = 1
    AND (
        SELECT array_agg(attname || ' ' || atttypid::regtype ORDER BY attnum) = e.columns AND bool_and(
            (attnotnull OR attname = 'lock_anchor')
            AND has_column_privilege('invitations_app', attrelid, attnum, 'SELECT') = (attname <> 'lock_anchor')
            AND has_column_privilege('invitations_app', attrelid, attnum, 'INSERT') =
                (attrelid = 'app.request_receipt'::regclass OR (attrelid = 'app.invitations'::regclass AND attname <> 'access_revoked'))
            AND has_column_privilege('invitations_app', attrelid, attnum, 'UPDATE') = (attname = 'lock_anchor')
            AND NOT EXISTS (
                SELECT FROM aclexplode(attacl)
                WHERE grantee <> 'invitations_app'::regrole OR is_grantable
                    OR privilege_type NOT IN ('INSERT', 'SELECT', 'UPDATE')
            )
            AND CASE attname
                WHEN 'lock_anchor' THEN attgenerated = 'v' AND pg_get_expr(adbin, adrelid) IS NOT DISTINCT FROM 'true'
                WHEN 'access_revoked' THEN pg_get_expr(adbin, adrelid) IS NOT DISTINCT FROM 'false'
                WHEN 'accepted_at' THEN pg_get_expr(adbin, adrelid) IS NOT DISTINCT FROM 'clock_timestamp()'
                ELSE NOT atthasdef
            END
        )
        FROM pg_catalog.pg_attribute
        LEFT JOIN pg_catalog.pg_attrdef ON adrelid = attrelid AND adnum = attnum
        WHERE attrelid = c.oid AND attnum > 0 AND NOT attisdropped
    ) IS TRUE
)
AND ARRAY(
    SELECT pg_get_constraintdef(oid) FROM pg_catalog.pg_constraint
    WHERE conrelid = 'app.invitations'::regclass AND contype = 'c'
    ORDER BY pg_get_constraintdef(oid) COLLATE "C"
) = ARRAY[
    $$CHECK ((created_by <> '00000000-0000-0000-0000-000000000000'::uuid))$$,
    $$CHECK ((email <> ''::text))$$,
    $$CHECK ((id <> '00000000-0000-0000-0000-000000000000'::uuid))$$,
    $$CHECK ((team_id <> '00000000-0000-0000-0000-000000000000'::uuid))$$
]
AND ARRAY(
    SELECT pg_get_constraintdef(oid) FROM pg_catalog.pg_constraint
    WHERE conrelid = 'app.request_receipt'::regclass AND contype = 'c'
    ORDER BY pg_get_constraintdef(oid) COLLATE "C"
) = ARRAY[
    'CHECK (((http_status >= 200) AND (http_status <= 299)))',
    'CHECK ((comparison_version > 0))',
    $$CHECK ((idempotency_key <> '00000000-0000-0000-0000-000000000000'::uuid))$$,
    $$CHECK ((operation <> ''::text))$$,
    'CHECK ((response_version > 0))'
]
AND NOT has_any_column_privilege('invitations_app', 'app.invitation', 'SELECT,INSERT,UPDATE,REFERENCES')
AND NOT EXISTS (TABLE app.invitation)
FROM expected e JOIN pg_catalog.pg_class c ON c.oid = e.relation;
