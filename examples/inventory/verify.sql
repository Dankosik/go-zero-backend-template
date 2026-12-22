WITH expected (relation, columns, pk_def, unique_count, fk_target, fk_def, fk_def_qualified) AS (
    VALUES
        ('app.stock_item'::regclass,
         ARRAY['tenant_id uuid', 'sku text', 'available bigint'],
         'PRIMARY KEY (tenant_id, sku)', 1, NULL::regclass, ''::text, ''::text),
        ('app.stock_reservation'::regclass,
         ARRAY['tenant_id uuid', 'reservation_id uuid', 'order_id uuid', 'principal_id uuid',
               'request_key uuid', 'sku text', 'quantity bigint', 'created_at timestamp with time zone'],
         'PRIMARY KEY (tenant_id, reservation_id)', 2,
         'app.stock_item'::regclass,
         'FOREIGN KEY (tenant_id, sku) REFERENCES stock_item(tenant_id, sku)',
         'FOREIGN KEY (tenant_id, sku) REFERENCES app.stock_item(tenant_id, sku)'),
        ('app.stock_reservation_decision'::regclass,
         ARRAY['tenant_id uuid', 'reservation_id uuid', 'principal_id uuid', 'request_key uuid',
               'outcome text', 'reason text', 'evidence_ref text', 'decided_at timestamp with time zone'],
         'PRIMARY KEY (tenant_id, reservation_id)', 2,
         'app.stock_reservation'::regclass,
         'FOREIGN KEY (tenant_id, reservation_id) REFERENCES stock_reservation(tenant_id, reservation_id)',
         'FOREIGN KEY (tenant_id, reservation_id) REFERENCES app.stock_reservation(tenant_id, reservation_id)')
)
SELECT count(*) = 3 AND bool_and(
    c.relkind = 'r' AND c.relpersistence = 'p' AND NOT c.relrowsecurity
    AND c.relowner = 'inventory_migrator'::regrole
    AND NOT EXISTS (
        SELECT FROM aclexplode(c.relacl)
        WHERE grantee <> c.relowner
    )
    AND NOT has_table_privilege('inventory_app', c.oid, 'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
    AND EXISTS (
        SELECT FROM pg_catalog.pg_constraint
        WHERE conrelid = c.oid AND contype = 'p' AND pg_get_constraintdef(oid) = e.pk_def
    )
    AND (SELECT count(*) FROM pg_catalog.pg_index WHERE indrelid = c.oid AND indisunique) = e.unique_count
    AND (e.fk_target IS NULL OR EXISTS (
        SELECT FROM pg_catalog.pg_constraint
        WHERE conrelid = c.oid AND contype = 'f' AND confrelid = e.fk_target
            AND pg_get_constraintdef(oid) IN (e.fk_def, e.fk_def_qualified)
    ))
    AND (
        SELECT array_agg(attname || ' ' || atttypid::regtype ORDER BY attnum) = e.columns AND bool_and(
            attnotnull
            AND has_column_privilege('inventory_app', attrelid, attnum, 'SELECT')
            AND has_column_privilege('inventory_app', attrelid, attnum, 'INSERT') =
                (attrelid IN ('app.stock_reservation'::regclass, 'app.stock_reservation_decision'::regclass)
                 AND attname NOT IN ('created_at', 'decided_at'))
            AND has_column_privilege('inventory_app', attrelid, attnum, 'UPDATE') =
                (attrelid = 'app.stock_item'::regclass AND attname = 'available')
            AND NOT EXISTS (
                SELECT FROM aclexplode(attacl)
                WHERE (grantee <> 'inventory_app'::regrole
                       AND NOT (to_regclass('app.inbox') IS NOT NULL
                                AND to_regrole('inventory_worker') IS NOT NULL
                                AND grantee = to_regrole('inventory_worker')))
                    OR is_grantable
                    OR privilege_type NOT IN ('INSERT', 'SELECT', 'UPDATE')
            )
            AND CASE attname
                WHEN 'created_at' THEN pg_get_expr(adbin, adrelid) IS NOT DISTINCT FROM 'clock_timestamp()'
                WHEN 'decided_at' THEN pg_get_expr(adbin, adrelid) IS NOT DISTINCT FROM 'clock_timestamp()'
                ELSE NOT atthasdef
            END
        )
        FROM pg_catalog.pg_attribute
        LEFT JOIN pg_catalog.pg_attrdef ON adrelid = attrelid AND adnum = attnum
        WHERE attrelid = c.oid AND attnum > 0 AND NOT attisdropped
    ) IS TRUE
)
AND EXISTS (
    SELECT FROM pg_catalog.pg_constraint
    WHERE conrelid = 'app.stock_reservation'::regclass AND contype = 'u'
        AND pg_get_constraintdef(oid) = 'UNIQUE (tenant_id, principal_id, request_key)'
)
AND EXISTS (
    SELECT FROM pg_catalog.pg_constraint
    WHERE conrelid = 'app.stock_reservation_decision'::regclass AND contype = 'u'
        AND pg_get_constraintdef(oid) = 'UNIQUE (tenant_id, principal_id, outcome, request_key)'
)
AND ARRAY(
    SELECT pg_get_constraintdef(oid) FROM pg_catalog.pg_constraint
    WHERE conrelid = 'app.stock_item'::regclass AND contype = 'c'
    ORDER BY pg_get_constraintdef(oid) COLLATE "C"
) = ARRAY[
    'CHECK ((available >= 0))',
    $$CHECK ((sku <> ''::text))$$,
    $$CHECK ((tenant_id <> '00000000-0000-0000-0000-000000000000'::uuid))$$
]
AND ARRAY(
    SELECT pg_get_constraintdef(oid) FROM pg_catalog.pg_constraint
    WHERE conrelid = 'app.stock_reservation'::regclass AND contype = 'c'
    ORDER BY pg_get_constraintdef(oid) COLLATE "C"
) = ARRAY[
    $$CHECK ((order_id <> '00000000-0000-0000-0000-000000000000'::uuid))$$,
    $$CHECK ((principal_id <> '00000000-0000-0000-0000-000000000000'::uuid))$$,
    'CHECK ((quantity > 0))',
    $$CHECK ((request_key <> '00000000-0000-0000-0000-000000000000'::uuid))$$,
    $$CHECK ((reservation_id <> '00000000-0000-0000-0000-000000000000'::uuid))$$,
    $$CHECK ((sku <> ''::text))$$,
    $$CHECK ((tenant_id <> '00000000-0000-0000-0000-000000000000'::uuid))$$
]
AND ARRAY(
    SELECT pg_get_constraintdef(oid) FROM pg_catalog.pg_constraint
    WHERE conrelid = 'app.stock_reservation_decision'::regclass AND contype = 'c'
    ORDER BY pg_get_constraintdef(oid) COLLATE "C"
) = ARRAY[
    $$CHECK ((evidence_ref <> ''::text))$$,
    $$CHECK ((outcome = ANY (ARRAY['confirmed'::text, 'released'::text])))$$,
    $$CHECK ((principal_id <> '00000000-0000-0000-0000-000000000000'::uuid))$$,
    $$CHECK ((reason <> ''::text))$$,
    $$CHECK ((request_key <> '00000000-0000-0000-0000-000000000000'::uuid))$$,
    $$CHECK ((reservation_id <> '00000000-0000-0000-0000-000000000000'::uuid))$$,
    $$CHECK ((tenant_id <> '00000000-0000-0000-0000-000000000000'::uuid))$$
]
FROM expected e JOIN pg_catalog.pg_class c ON c.oid = e.relation;
