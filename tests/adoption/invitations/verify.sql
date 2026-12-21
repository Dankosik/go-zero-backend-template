SELECT EXISTS (
    SELECT FROM pg_catalog.pg_class
    WHERE oid = 'app.invitation'::regclass
      AND relkind = 'r' AND relpersistence = 'p' AND NOT relrowsecurity
      AND relowner = 'invitations_migrator'::regrole
      AND NOT EXISTS (SELECT FROM aclexplode(relacl) WHERE grantee <> relowner)
)
AND (
    SELECT count(*) = 5 AND bool_and(
        attnotnull
        AND (attname, atttypid) IN (
            ('id', 'uuid'::regtype),
            ('tenant_id', 'text'::regtype),
            ('principal_id', 'text'::regtype),
            ('request_key', 'uuid'::regtype),
            ('email', 'text'::regtype)
        )
        AND has_column_privilege('invitations_app', attrelid, attnum, 'INSERT')
        AND has_column_privilege('invitations_app', attrelid, attnum, 'SELECT') = (attname <> 'request_key')
        AND NOT EXISTS (
            SELECT FROM aclexplode(attacl)
            WHERE grantee <> 'invitations_app'::regrole OR is_grantable
               OR privilege_type NOT IN ('INSERT', 'SELECT')
        )
    )
    FROM pg_catalog.pg_attribute
    WHERE attrelid = 'app.invitation'::regclass AND attnum > 0 AND NOT attisdropped
)
AND (
    SELECT array_agg(pg_get_constraintdef(oid) ORDER BY pg_get_constraintdef(oid) COLLATE "C") = ARRAY[
        $$CHECK ((email <> ''::text))$$,
        $$CHECK ((id <> '00000000-0000-0000-0000-000000000000'::uuid))$$,
        $$CHECK ((principal_id <> ''::text))$$,
        $$CHECK ((request_key <> '00000000-0000-0000-0000-000000000000'::uuid))$$,
        $$CHECK ((tenant_id <> ''::text))$$,
        'PRIMARY KEY (id)',
        'UNIQUE (tenant_id, principal_id, request_key)'
    ]
    FROM pg_catalog.pg_constraint
    WHERE conrelid = 'app.invitation'::regclass AND contype IN ('c', 'p', 'u')
)
AND (
    SELECT count(*) = 2 FROM pg_catalog.pg_index
    WHERE indrelid = 'app.invitation'::regclass AND indisunique
);
