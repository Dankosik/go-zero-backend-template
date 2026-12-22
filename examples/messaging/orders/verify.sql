SELECT has_table_privilege('orders_app', 'app.order_draft', 'INSERT')
AND has_column_privilege('orders_app', 'app.order_draft', 'product_id', 'SELECT')
AND has_column_privilege('orders_app', 'app.order_draft', 'status', 'UPDATE')
AND has_column_privilege('orders_app', 'app.order_draft', 'revision', 'UPDATE')
AND has_table_privilege('orders_app', 'app.draft_request', 'INSERT')
AND has_table_privilege('orders_app', 'app.draft_request', 'SELECT')
AND NOT has_any_column_privilege('orders_app', 'app.draft_request', 'UPDATE')
AND NOT has_table_privilege('orders_app', 'app.draft_request', 'DELETE,TRUNCATE')
AND has_table_privilege('orders_app', 'app.request_receipt', 'INSERT')
AND has_table_privilege('orders_app', 'app.request_receipt', 'SELECT')
AND NOT has_any_column_privilege('orders_app', 'app.request_receipt', 'UPDATE')
AND NOT has_table_privilege('orders_app', 'app.request_receipt', 'DELETE,TRUNCATE')
AND NOT has_any_column_privilege('orders_worker', 'app.request_receipt', 'SELECT,INSERT,UPDATE')
AND NOT has_table_privilege('orders_worker', 'app.request_receipt', 'DELETE,TRUNCATE')
AND has_column_privilege('orders_worker', 'app.order_draft', 'status', 'UPDATE')
AND has_column_privilege('orders_worker', 'app.order_draft', 'revision', 'UPDATE')
AND has_column_privilege('orders_worker', 'app.draft_request', 'publication_binding', 'SELECT')
AND NOT has_column_privilege('orders_worker', 'app.draft_request', 'response', 'SELECT')
AND NOT has_any_column_privilege('orders_worker', 'app.draft_request', 'INSERT,UPDATE')
AND NOT has_table_privilege('orders_worker', 'app.draft_request', 'DELETE,TRUNCATE')
AND has_table_privilege('orders_worker', 'app.publication_repair', 'INSERT')
AND has_table_privilege('orders_worker', 'app.publication_repair', 'SELECT')
AND NOT has_any_column_privilege('orders_worker', 'app.publication_repair', 'UPDATE')
AND NOT has_table_privilege('orders_worker', 'app.publication_repair', 'DELETE,TRUNCATE')
AND has_column_privilege('orders_app', 'app.publication_repair', 'action', 'SELECT')
AND NOT has_column_privilege('orders_app', 'app.publication_repair', 'actor', 'SELECT')
AND NOT has_any_column_privilege('orders_app', 'app.publication_repair', 'INSERT,UPDATE')
AND NOT has_table_privilege('orders_app', 'app.publication_repair', 'DELETE,TRUNCATE')
AND EXISTS (SELECT FROM pg_catalog.pg_constraint
            WHERE conrelid='app.order_draft'::regclass AND contype='u'
              AND convalidated AND NOT condeferrable
              AND pg_get_constraintdef(oid)='UNIQUE (tenant_id, principal_id, idempotency_key)')
AND EXISTS (SELECT FROM pg_catalog.pg_constraint
            WHERE conrelid='app.draft_request'::regclass AND contype='p'
              AND convalidated AND NOT condeferrable
              AND pg_get_constraintdef(oid)='PRIMARY KEY (tenant_id, principal_id, operation, idempotency_key)')
AND EXISTS (SELECT FROM pg_catalog.pg_constraint
            WHERE conrelid='app.request_receipt'::regclass AND contype='p'
              AND convalidated AND NOT condeferrable
              AND pg_get_constraintdef(oid)='PRIMARY KEY (tenant_id, principal_id, operation, idempotency_key)')
AND ARRAY(
    SELECT pg_get_constraintdef(oid) FROM pg_catalog.pg_constraint
    WHERE conrelid='app.request_receipt'::regclass AND contype='c' AND convalidated
    ORDER BY pg_get_constraintdef(oid) COLLATE "C"
) = ARRAY[
    'CHECK (((http_status >= 200) AND (http_status <= 299)))',
    'CHECK ((comparison_version > 0))',
    $$CHECK ((idempotency_key <> '00000000-0000-0000-0000-000000000000'::uuid))$$,
    $$CHECK ((operation <> ''::text))$$,
    'CHECK ((response_version > 0))'
];
