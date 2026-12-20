SELECT has_table_privilege('projection_worker', 'app.inbox', 'INSERT')
AND has_table_privilege('projection_worker', 'app.inbox', 'SELECT')
AND NOT has_table_privilege('projection_worker', 'app.inbox', 'UPDATE,DELETE,TRUNCATE')
AND has_table_privilege('projection_worker', 'app.inbox_quarantine', 'INSERT')
AND EXISTS (SELECT FROM pg_catalog.pg_index
            WHERE indexrelid='app.inbox_recovery_active_case'::regclass
              AND indrelid='app.inbox_recovery'::regclass AND indisvalid AND indisready AND indisunique
              AND indnkeyatts=1 AND pg_get_indexdef(indexrelid,1,true)='quarantine_id'
              AND pg_get_expr(indpred,indrelid)='(finished_at IS NULL)')
AND NOT has_column_privilege('projection_worker', 'app.inbox_quarantine', 'original_payload', 'UPDATE')
AND has_table_privilege('projection_worker', 'app.projection', 'INSERT')
AND has_column_privilege('projection_worker', 'app.projection', 'revision', 'UPDATE')
AND has_column_privilege('projection_worker', 'app.projection', 'quantity', 'UPDATE')
AND NOT has_column_privilege('projection_worker', 'app.projection', 'product_id', 'UPDATE')
AND has_table_privilege('projection_worker', 'app.projection_changes', 'INSERT')
AND has_table_privilege('projection_worker', 'app.pending_event', 'SELECT')
AND has_column_privilege('projection_worker', 'app.projection_changes', 'publication_binding', 'UPDATE')
AND NOT has_column_privilege('projection_worker', 'app.projection_changes', 'delivery', 'UPDATE')
AND NOT has_table_privilege('projection_worker', 'app.projection_changes', 'DELETE,TRUNCATE')
AND EXISTS (SELECT FROM pg_catalog.pg_index
            WHERE indexrelid='app.projection_changes_pending'::regclass
              AND indrelid='app.projection_changes'::regclass AND indisvalid AND indisready)
AND EXISTS (SELECT FROM pg_catalog.pg_constraint
            WHERE conrelid='app.projection_changes'::regclass AND contype='p'
              AND convalidated AND NOT condeferrable
              AND pg_get_constraintdef(oid)='PRIMARY KEY (logical_consumer, event_id)')
AND EXISTS (SELECT FROM pg_catalog.pg_constraint
            WHERE conrelid='app.projection_changes'::regclass AND contype='u'
              AND convalidated AND NOT condeferrable
              AND pg_get_constraintdef(oid)='UNIQUE (logical_consumer, entity, revision)');
