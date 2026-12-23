SELECT EXISTS (
    SELECT FROM pg_catalog.pg_class
    WHERE oid = 'app.outbox_publication'::regclass
      AND relkind = 'r' AND relpersistence = 'p' AND NOT relrowsecurity
      AND relowner = 'invitations_migrator'::regrole
      AND NOT EXISTS (SELECT FROM aclexplode(relacl) WHERE grantee <> relowner)
)
AND (
    SELECT count(*) = 3 AND bool_and(
        attnotnull
        AND (attname, atttypid) IN (
            ('job_id', 'bigint'::regtype),
            ('event_id', 'uuid'::regtype),
            ('binding', 'bytea'::regtype)
        )
        AND has_column_privilege('invitations_app', attrelid, attnum, 'INSERT')
        AND has_column_privilege('invitations_worker', attrelid, attnum, 'SELECT')
        AND NOT EXISTS (
            SELECT FROM aclexplode(attacl)
            WHERE is_grantable OR (grantee, privilege_type) NOT IN (
                ('invitations_app'::regrole, 'INSERT'),
                ('invitations_worker'::regrole, 'SELECT')
            )
        )
    )
    FROM pg_catalog.pg_attribute
    WHERE attrelid = 'app.outbox_publication'::regclass AND attnum > 0 AND NOT attisdropped
)
AND (
    SELECT array_agg(pg_get_constraintdef(oid) ORDER BY pg_get_constraintdef(oid) COLLATE "C") = ARRAY[
        'CHECK ((octet_length(binding) = 32))',
        'PRIMARY KEY (job_id)',
        'UNIQUE (event_id)'
    ]
    FROM pg_catalog.pg_constraint
    WHERE conrelid = 'app.outbox_publication'::regclass AND contype IN ('c', 'p', 'u')
)
AND CASE
    WHEN to_regclass('app.publication_repair') IS NOT NULL THEN
        EXISTS (
            SELECT FROM pg_catalog.pg_class
            WHERE oid = to_regclass('app.publication_repair')
              AND relkind = 'r' AND relpersistence = 'p' AND NOT relrowsecurity
              AND relowner = 'invitations_migrator'::regrole
        )
        AND has_table_privilege('invitations_worker', to_regclass('app.publication_repair'), 'SELECT')
        AND has_table_privilege('invitations_worker', to_regclass('app.publication_repair'), 'INSERT')
        AND NOT has_any_column_privilege('invitations_worker', to_regclass('app.publication_repair'), 'UPDATE')
        AND NOT has_table_privilege('invitations_worker', to_regclass('app.publication_repair'), 'DELETE,TRUNCATE')
        AND NOT has_any_column_privilege('invitations_app', to_regclass('app.publication_repair'), 'SELECT,INSERT,UPDATE')
        AND NOT has_table_privilege('invitations_app', to_regclass('app.publication_repair'), 'DELETE,TRUNCATE')
        AND EXISTS (
            SELECT FROM pg_catalog.pg_index
            WHERE indexrelid = to_regclass('app.publication_disposed_once')
              AND indrelid = to_regclass('app.publication_repair') AND indisvalid AND indisready AND indisunique
              AND indnkeyatts = 1 AND pg_get_indexdef(indexrelid, 1, true) = 'job_id'
              AND pg_get_expr(indpred, indrelid) = $$(action = 'dispose'::text)$$
        )
        AND EXISTS (
            SELECT FROM pg_catalog.pg_constraint
            WHERE conrelid = to_regclass('app.publication_repair') AND contype = 'p'
              AND convalidated AND NOT condeferrable
              AND pg_get_constraintdef(oid) = 'PRIMARY KEY (approval_id)'
        )
        AND EXISTS (
            SELECT FROM pg_catalog.pg_constraint
            WHERE conrelid = to_regclass('app.publication_repair') AND contype = 'c'
              AND convalidated AND NOT condeferrable
              AND pg_get_constraintdef(oid) = $$CHECK (((action <> 'retry'::text) OR ((accepted_seq = (0)::numeric) AND (NOT confirmed_metadata) AND history_complete)))$$
        )
    ELSE false
END
AND to_regclass('app.mail_deliveries') IS NULL;
