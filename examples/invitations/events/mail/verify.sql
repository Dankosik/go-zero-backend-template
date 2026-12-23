SELECT has_table_privilege('mail_worker', 'app.inbox', 'INSERT')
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
AND has_table_privilege('mail_worker', 'app.mail_delivery_recovery', 'INSERT')
AND has_table_privilege('mail_worker', 'app.mail_delivery_recovery', 'SELECT')
AND NOT has_any_column_privilege('mail_worker', 'app.mail_delivery_recovery', 'UPDATE')
AND NOT has_table_privilege('mail_worker', 'app.mail_delivery_recovery', 'DELETE,TRUNCATE')
AND EXISTS (SELECT FROM pg_index WHERE indexrelid=to_regclass('app.mail_delivery_recovery_closed_once')
            AND indrelid='app.mail_delivery_recovery'::regclass AND indisunique)
AND to_regclass('app.mail_deliveries_open_idx') IS NOT NULL
AND to_regclass('app.mail_deliveries_source_idx') IS NOT NULL
AND EXISTS (SELECT FROM pg_constraint WHERE conrelid='app.mail_deliveries'::regclass
            AND conname='mail_reconciliation_evidence' AND convalidated)
AND EXISTS (SELECT FROM pg_catalog.pg_constraint
            WHERE conrelid='app.mail_deliveries'::regclass
              AND conname='mail_pending_invariant'
              AND contype='c'
              AND convalidated
              AND NOT condeferrable
              AND pg_get_constraintdef(oid)=$$CHECK (((status <> 'pending'::text) OR ((attempt_count = 0) AND (uncertain_since IS NULL))))$$)
AND EXISTS (SELECT FROM pg_catalog.pg_constraint
            WHERE conrelid='app.inbox'::regclass AND contype='p'
              AND convalidated AND NOT condeferrable
              AND pg_get_constraintdef(oid)='PRIMARY KEY (logical_consumer, event_id)')
AND EXISTS (SELECT FROM pg_catalog.pg_constraint
            WHERE conrelid='app.inbox_quarantine'::regclass AND contype='u'
              AND convalidated AND NOT condeferrable
              AND pg_get_constraintdef(oid)='UNIQUE (logical_consumer, stream, stream_generation, stream_sequence)')
AND has_table_privilege('mail_worker', 'app.mail_deliveries', 'SELECT')
AND (SELECT bool_and(has_column_privilege('mail_worker', 'app.mail_deliveries', col, 'INSERT'))
        FROM unnest(ARRAY['delivery_id','delivery_key','source_kind','source_id',
            'template_name','template_version','send_by']) AS col)
AND (SELECT bool_and(NOT has_column_privilege('mail_worker', 'app.mail_deliveries', col, 'INSERT'))
        FROM unnest(ARRAY['status','dedupe_scope','request_sha256','active_attempt_id','attempt_count',
            'first_attempted_at','last_attempted_at','uncertain_since',
            'provider_name','provider_message_id','provider_replayed',
            'cancel_reason','last_error_code','river_job_id','created_at','accepted_at','finalized_at']) AS col)
AND (SELECT bool_and(has_column_privilege('mail_worker', 'app.mail_deliveries', col, 'UPDATE'))
        FROM unnest(ARRAY['status','dedupe_scope','request_sha256','active_attempt_id','attempt_count',
            'first_attempted_at','last_attempted_at','uncertain_since',
            'provider_name','provider_message_id','provider_replayed',
            'cancel_reason','last_error_code','river_job_id','accepted_at','finalized_at']) AS col)
AND (SELECT bool_and(NOT has_column_privilege('mail_worker', 'app.mail_deliveries', col, 'UPDATE'))
        FROM unnest(ARRAY['delivery_id','delivery_key','source_kind','source_id',
            'template_name','template_version','send_by','created_at']) AS col)
AND NOT has_table_privilege('mail_worker', 'app.mail_deliveries', 'DELETE,TRUNCATE')
AND EXISTS (SELECT FROM pg_catalog.pg_constraint
            WHERE conrelid='app.mail_deliveries'::regclass AND contype='p'
              AND convalidated AND NOT condeferrable AND pg_get_constraintdef(oid)='PRIMARY KEY (delivery_id)')
AND EXISTS (SELECT FROM pg_catalog.pg_constraint
            WHERE conrelid='app.mail_deliveries'::regclass AND contype='u'
              AND convalidated AND NOT condeferrable AND pg_get_constraintdef(oid)='UNIQUE (delivery_key)')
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
