SELECT EXISTS (
    SELECT FROM pg_catalog.pg_class
    WHERE oid = 'app.outbox_publication'::regclass
      AND relkind = 'r' AND relpersistence = 'p' AND NOT relrowsecurity
      AND relowner = 'payments_migrator'::regrole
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
        AND has_column_privilege('payments_worker', attrelid, attnum, 'INSERT')
        AND has_column_privilege('payments_worker', attrelid, attnum, 'SELECT')
        AND NOT has_column_privilege('payments_app', attrelid, attnum, 'SELECT')
        AND NOT has_column_privilege('payments_app', attrelid, attnum, 'INSERT')
        AND NOT EXISTS (
            SELECT FROM aclexplode(attacl)
            WHERE is_grantable OR (grantee, privilege_type) NOT IN (
                ('payments_worker'::regrole, 'INSERT'),
                ('payments_worker'::regrole, 'SELECT')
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
);
