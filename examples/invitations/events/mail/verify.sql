SELECT to_regclass('app.mail_deliveries') IS NOT NULL
AND has_table_privilege('mail_worker', 'app.mail_deliveries', 'SELECT')
AND has_any_column_privilege('mail_worker', 'app.mail_deliveries', 'INSERT')
AND has_any_column_privilege('mail_worker', 'app.mail_deliveries', 'UPDATE')
AND NOT has_table_privilege('mail_worker', 'app.mail_deliveries', 'DELETE,TRUNCATE')
AND has_table_privilege('mail_worker', 'app.inbox', 'INSERT')
AND has_table_privilege('mail_worker', 'app.inbox', 'SELECT')
AND NOT has_table_privilege('mail_worker', 'app.inbox', 'UPDATE,DELETE,TRUNCATE')
AND has_table_privilege('mail_worker', 'app.inbox_quarantine', 'INSERT')
AND has_table_privilege('mail_worker', 'app.inbox_quarantine', 'SELECT')
AND has_column_privilege('mail_worker', 'app.inbox_quarantine', 'last_seen_at', 'UPDATE')
AND has_column_privilege('mail_worker', 'app.inbox_quarantine', 'attempt_count', 'UPDATE')
AND has_column_privilege('mail_worker', 'app.inbox_quarantine', 'resolution_state', 'UPDATE')
AND NOT has_column_privilege('mail_worker', 'app.inbox_quarantine', 'original_headers', 'UPDATE')
AND NOT has_column_privilege('mail_worker', 'app.inbox_quarantine', 'original_payload', 'UPDATE')
AND NOT has_table_privilege('mail_worker', 'app.inbox_quarantine', 'UPDATE,DELETE,TRUNCATE')
AND EXISTS (SELECT FROM pg_catalog.pg_constraint
            WHERE conrelid='app.inbox'::regclass AND contype='p'
              AND convalidated AND NOT condeferrable
              AND pg_get_constraintdef(oid)='PRIMARY KEY (logical_consumer, event_id)')
AND EXISTS (SELECT FROM pg_catalog.pg_constraint
            WHERE conrelid='app.inbox_quarantine'::regclass AND contype='u'
              AND convalidated AND NOT condeferrable
              AND pg_get_constraintdef(oid)='UNIQUE (logical_consumer, stream, stream_generation, stream_sequence)');
