SELECT to_regclass('app.mail_deliveries') IS NOT NULL
AND to_regclass('app.mail_delivery_recovery') IS NOT NULL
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
AND NOT has_column_privilege('mail_worker', 'app.inbox_quarantine', 'original_headers', 'UPDATE')
AND NOT has_column_privilege('mail_worker', 'app.inbox_quarantine', 'original_payload', 'UPDATE')
AND NOT has_table_privilege('mail_worker', 'app.inbox_quarantine', 'UPDATE,DELETE,TRUNCATE')
AND has_column_privilege('mail_worker', 'app.inbox_quarantine', 'redrive_id', 'UPDATE')
AND has_column_privilege('mail_worker', 'app.inbox_quarantine', 'resolution_state', 'UPDATE')
AND has_table_privilege('mail_worker', 'app.inbox_recovery', 'INSERT')
AND has_table_privilege('mail_worker', 'app.inbox_recovery', 'SELECT')
AND has_column_privilege('mail_worker', 'app.inbox_recovery', 'result', 'UPDATE')
AND has_column_privilege('mail_worker', 'app.inbox_recovery', 'finished_at', 'UPDATE')
AND NOT has_table_privilege('mail_worker', 'app.inbox_recovery', 'UPDATE,DELETE,TRUNCATE')
AND EXISTS (SELECT FROM pg_catalog.pg_constraint
            WHERE conrelid='app.inbox'::regclass AND contype='p'
              AND convalidated AND NOT condeferrable
              AND pg_get_constraintdef(oid)='PRIMARY KEY (logical_consumer, event_id)')
AND EXISTS (SELECT FROM pg_catalog.pg_constraint
            WHERE conrelid='app.inbox_quarantine'::regclass AND contype='u'
              AND convalidated AND NOT condeferrable
              AND pg_get_constraintdef(oid)='UNIQUE (logical_consumer, stream, stream_generation, stream_sequence)')
AND CASE
    WHEN to_regclass('app.inbox_subscription') IS NOT NULL
        AND to_regclass('app.inbox_reconcile_gaps') IS NOT NULL THEN
        has_table_privilege('mail_worker', to_regclass('app.inbox_subscription'), 'SELECT')
        AND has_table_privilege('mail_worker', to_regclass('app.inbox_subscription'), 'INSERT')
        AND has_column_privilege('mail_worker', to_regclass('app.inbox_subscription'), 'through_sequence', 'UPDATE')
        AND has_column_privilege('mail_worker', to_regclass('app.inbox_subscription'), 'pending_sequences', 'UPDATE')
        AND has_column_privilege('mail_worker', to_regclass('app.inbox_subscription'), 'earliest_deadline', 'UPDATE')
        AND has_column_privilege('mail_worker', to_regclass('app.inbox_subscription'), 'completed_at', 'UPDATE')
        AND has_column_privilege('mail_worker', to_regclass('app.inbox_subscription'), 'duration_ms', 'UPDATE')
        AND has_column_privilege('mail_worker', to_regclass('app.inbox_subscription'), 'pass_count', 'UPDATE')
        AND NOT has_column_privilege('mail_worker', to_regclass('app.inbox_subscription'), 'start_sequence', 'UPDATE')
        AND NOT has_column_privilege('mail_worker', to_regclass('app.inbox_subscription'), 'source_created_ns', 'UPDATE')
        AND NOT has_table_privilege('mail_worker', to_regclass('app.inbox_subscription'), 'UPDATE,DELETE,TRUNCATE')
        AND has_table_privilege('mail_worker', to_regclass('app.inbox_reconcile_gaps'), 'SELECT')
        AND has_column_privilege('mail_worker', to_regclass('app.inbox_reconcile_gaps'), 'logical_consumer', 'INSERT')
        AND has_column_privilege('mail_worker', to_regclass('app.inbox_reconcile_gaps'), 'stream_generation', 'INSERT')
        AND has_column_privilege('mail_worker', to_regclass('app.inbox_reconcile_gaps'), 'from_sequence', 'INSERT')
        AND has_column_privilege('mail_worker', to_regclass('app.inbox_reconcile_gaps'), 'to_sequence', 'INSERT')
        AND has_column_privilege('mail_worker', to_regclass('app.inbox_reconcile_gaps'), 'reason', 'INSERT')
        AND NOT has_column_privilege('mail_worker', to_regclass('app.inbox_reconcile_gaps'), 'state', 'INSERT')
        AND NOT has_any_column_privilege('mail_worker', to_regclass('app.inbox_reconcile_gaps'), 'UPDATE')
        AND NOT has_table_privilege('mail_worker', to_regclass('app.inbox_reconcile_gaps'), 'DELETE,TRUNCATE')
        AND EXISTS (SELECT FROM pg_catalog.pg_constraint
                    WHERE conrelid=to_regclass('app.inbox_subscription') AND contype='p'
                      AND convalidated AND NOT condeferrable
                      AND pg_get_constraintdef(oid)='PRIMARY KEY (logical_consumer, stream_generation)')
        AND EXISTS (SELECT FROM pg_catalog.pg_constraint
                    WHERE conrelid=to_regclass('app.inbox_reconcile_gaps') AND contype='p'
                      AND convalidated AND NOT condeferrable
                      AND pg_get_constraintdef(oid)='PRIMARY KEY (logical_consumer, stream_generation, from_sequence, to_sequence)')
    ELSE false
END;
