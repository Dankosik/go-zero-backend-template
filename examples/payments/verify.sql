SELECT has_table_privilege('payments_app', 'app.request_receipt', 'SELECT')
AND has_table_privilege('payments_app', 'app.request_receipt', 'INSERT')
AND NOT has_any_column_privilege('payments_app', 'app.request_receipt', 'UPDATE')
AND NOT has_table_privilege('payments_app', 'app.request_receipt', 'DELETE,TRUNCATE')
AND NOT has_any_column_privilege('payments_worker', 'app.request_receipt', 'SELECT,INSERT,UPDATE')
AND NOT has_table_privilege('payments_worker', 'app.request_receipt', 'DELETE,TRUNCATE')
AND (SELECT count(*) = 12 AND bool_and(has_column_privilege('payments_app', 'app.payments', a.attname, 'SELECT'))
        FROM pg_catalog.pg_attribute a
        WHERE a.attrelid = 'app.payments'::regclass AND NOT a.attisdropped
          AND a.attname = ANY(ARRAY['payment_id','tenant_id','principal_id','reservation_id','order_id',
              'amount_minor','currency','pay_by','status','decline_code','created_at','finalized_at']))
AND NOT has_column_privilege('payments_app', 'app.payments', 'payment_token', 'SELECT')
AND (SELECT count(*) = 9 AND bool_and(has_column_privilege('payments_app', 'app.payments', a.attname, 'INSERT'))
        FROM pg_catalog.pg_attribute a
        WHERE a.attrelid = 'app.payments'::regclass AND NOT a.attisdropped
          AND a.attname = ANY(ARRAY['payment_id','tenant_id','principal_id','reservation_id','order_id',
              'amount_minor','currency','payment_token','pay_by']))
AND (SELECT bool_and(NOT has_column_privilege('payments_app', 'app.payments', col, 'INSERT'))
        FROM unnest(ARRAY['status','dedupe_scope','request_sha256','active_attempt_id',
            'dispatch_count','inquiry_count','first_dispatched_at','last_dispatched_at',
            'last_inquired_at','uncertain_since','not_found_since','provider_name',
            'provider_charge_id','provider_replayed','decline_code','evidence_source',
            'outcome_event_id','last_error_code','river_job_id','created_at','finalized_at']) AS col)
AND NOT has_any_column_privilege('payments_app', 'app.payments', 'UPDATE')
AND NOT has_table_privilege('payments_app', 'app.payments', 'DELETE,TRUNCATE')
AND has_table_privilege('payments_worker', 'app.payments', 'SELECT')
AND (SELECT bool_and(has_column_privilege('payments_worker', 'app.payments', col, 'UPDATE'))
        FROM unnest(ARRAY['payment_token','status','dedupe_scope','request_sha256','active_attempt_id',
            'dispatch_count','inquiry_count','first_dispatched_at','last_dispatched_at',
            'last_inquired_at','uncertain_since','not_found_since','provider_name',
            'provider_charge_id','provider_replayed','decline_code','evidence_source',
            'outcome_event_id','last_error_code','river_job_id','finalized_at']) AS col)
AND (SELECT count(*) = 9 AND bool_and(NOT has_column_privilege('payments_worker', 'app.payments', a.attname, 'UPDATE'))
        FROM pg_catalog.pg_attribute a
        WHERE a.attrelid = 'app.payments'::regclass AND NOT a.attisdropped
          AND a.attname = ANY(ARRAY['payment_id','tenant_id','principal_id','reservation_id','order_id',
              'amount_minor','currency','pay_by','created_at']))
AND NOT has_any_column_privilege('payments_worker', 'app.payments', 'INSERT')
AND NOT has_table_privilege('payments_worker', 'app.payments', 'DELETE,TRUNCATE')
AND has_table_privilege('payments_worker', 'app.payment_facts', 'SELECT')
AND has_table_privilege('payments_worker', 'app.payment_facts', 'INSERT')
AND NOT has_any_column_privilege('payments_worker', 'app.payment_facts', 'UPDATE')
AND NOT has_table_privilege('payments_worker', 'app.payment_facts', 'DELETE,TRUNCATE')
AND NOT has_any_column_privilege('payments_app', 'app.payment_facts', 'SELECT,INSERT,UPDATE')
AND NOT has_table_privilege('payments_app', 'app.payment_facts', 'DELETE,TRUNCATE')
AND has_table_privilege('payments_worker', 'app.payment_recovery', 'SELECT')
AND has_table_privilege('payments_worker', 'app.payment_recovery', 'INSERT')
AND NOT has_any_column_privilege('payments_worker', 'app.payment_recovery', 'UPDATE')
AND NOT has_table_privilege('payments_worker', 'app.payment_recovery', 'DELETE,TRUNCATE')
AND NOT has_any_column_privilege('payments_app', 'app.payment_recovery', 'SELECT,INSERT,UPDATE')
AND NOT has_table_privilege('payments_app', 'app.payment_recovery', 'DELETE,TRUNCATE')
AND EXISTS (
        SELECT FROM pg_catalog.pg_index i
        WHERE i.indexrelid = to_regclass('app.payments_reservation_unique_idx')
          AND i.indrelid = 'app.payments'::regclass
          AND i.indisunique
          AND i.indisvalid
          AND i.indisready
          AND i.indpred IS NULL
          AND i.indexprs IS NULL
          AND i.indnkeyatts = 2
          AND (SELECT array_agg(a.attname ORDER BY k.ord)
               FROM unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord)
               JOIN pg_catalog.pg_attribute a
                 ON a.attrelid = i.indrelid AND a.attnum = k.attnum
               WHERE k.ord <= i.indnkeyatts)
              = ARRAY['tenant_id', 'reservation_id']::name[]
)
AND EXISTS (SELECT FROM pg_catalog.pg_constraint
            WHERE conrelid = 'app.payments'::regclass
              AND conname = 'payments_order_id_nonzero'
              AND convalidated)
AND EXISTS (SELECT FROM pg_catalog.pg_constraint
            WHERE conrelid = 'app.payment_facts'::regclass
              AND conname = 'payment_facts_tenant_id_required')
AND EXISTS (SELECT FROM pg_catalog.pg_constraint
            WHERE conrelid = 'app.payment_facts'::regclass
              AND conname = 'payment_facts_order_id_nonzero'
              AND convalidated)
AND to_regclass('app.payments_open_idx') IS NOT NULL
AND to_regclass('app.payment_facts_reservation_idx') IS NOT NULL
AND EXISTS (SELECT FROM pg_catalog.pg_index
            WHERE indexrelid = to_regclass('app.payment_facts_tenant_reservation_idx')
              AND indrelid = 'app.payment_facts'::regclass
              AND indisvalid
              AND indisready)
AND to_regclass('app.payment_recovery_payment_idx') IS NOT NULL
