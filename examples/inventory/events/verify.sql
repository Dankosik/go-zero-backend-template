SELECT to_regclass('app.river_migration') IS NULL
AND NOT has_table_privilege('inventory_worker', 'app.stock_item', 'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
AND NOT has_table_privilege('inventory_worker', 'app.stock_reservation', 'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
AND NOT has_table_privilege('inventory_worker', 'app.stock_reservation_decision', 'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
AND (
    SELECT bool_and(
        has_column_privilege('inventory_worker', attrelid, attnum, 'SELECT') =
            (attrelid <> 'app.stock_reservation'::regclass OR attname NOT IN ('principal_id', 'request_key'))
        AND has_column_privilege('inventory_worker', attrelid, attnum, 'INSERT') =
            (attrelid = 'app.stock_reservation_decision'::regclass AND attname <> 'decided_at')
        AND has_column_privilege('inventory_worker', attrelid, attnum, 'UPDATE') =
            (attrelid = 'app.stock_item'::regclass AND attname = 'available')
    )
    FROM pg_catalog.pg_attribute
    WHERE attrelid IN ('app.stock_item'::regclass, 'app.stock_reservation'::regclass, 'app.stock_reservation_decision'::regclass)
      AND attnum > 0 AND NOT attisdropped
)
AND has_table_privilege('inventory_worker', 'app.inbox', 'SELECT')
AND has_table_privilege('inventory_worker', 'app.inbox', 'INSERT')
AND NOT has_table_privilege('inventory_worker', 'app.inbox', 'UPDATE,DELETE,TRUNCATE')
AND NOT has_any_column_privilege('inventory_app', 'app.inbox', 'SELECT,INSERT,UPDATE')
AND NOT has_table_privilege('inventory_app', 'app.inbox', 'DELETE,TRUNCATE')
AND has_table_privilege('inventory_worker', 'app.inbox_quarantine', 'SELECT')
AND has_table_privilege('inventory_worker', 'app.inbox_quarantine', 'INSERT')
AND has_column_privilege('inventory_worker', 'app.inbox_quarantine', 'last_seen_at', 'UPDATE')
AND has_column_privilege('inventory_worker', 'app.inbox_quarantine', 'attempt_count', 'UPDATE')
AND has_column_privilege('inventory_worker', 'app.inbox_quarantine', 'resolution_state', 'UPDATE')
AND NOT has_column_privilege('inventory_worker', 'app.inbox_quarantine', 'original_headers', 'UPDATE')
AND NOT has_column_privilege('inventory_worker', 'app.inbox_quarantine', 'original_payload', 'UPDATE')
AND NOT has_table_privilege('inventory_worker', 'app.inbox_quarantine', 'UPDATE,DELETE,TRUNCATE')
AND NOT has_any_column_privilege('inventory_app', 'app.inbox_quarantine', 'SELECT,INSERT,UPDATE')
AND NOT has_table_privilege('inventory_app', 'app.inbox_quarantine', 'DELETE,TRUNCATE')
AND EXISTS (
    SELECT FROM pg_catalog.pg_constraint
    WHERE conrelid = 'app.inbox'::regclass AND contype = 'p'
      AND convalidated AND NOT condeferrable
      AND pg_get_constraintdef(oid) = 'PRIMARY KEY (logical_consumer, event_id)'
)
AND EXISTS (
    SELECT FROM pg_catalog.pg_constraint
    WHERE conrelid = 'app.inbox_quarantine'::regclass AND contype = 'u'
      AND convalidated AND NOT condeferrable
      AND pg_get_constraintdef(oid) = 'UNIQUE (logical_consumer, stream, stream_generation, stream_sequence)'
);
