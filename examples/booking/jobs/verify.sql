SELECT (SELECT bool_and(has_column_privilege('booking_app', 'app.mail_deliveries', col, 'INSERT'))
        FROM unnest(ARRAY['delivery_id','delivery_key','source_kind','source_id',
            'template_name','template_version','send_by']) AS col)
AND (SELECT bool_and(NOT has_column_privilege('booking_app', 'app.mail_deliveries', col, 'INSERT'))
        FROM unnest(ARRAY['status','dedupe_scope','request_sha256','active_attempt_id','attempt_count',
            'first_attempted_at','last_attempted_at','uncertain_since',
            'provider_name','provider_message_id','provider_replayed',
            'cancel_reason','last_error_code','river_job_id','created_at','accepted_at','finalized_at']) AS col)
AND NOT has_any_column_privilege('booking_app', 'app.mail_deliveries', 'SELECT,UPDATE')
AND NOT has_table_privilege('booking_app', 'app.mail_deliveries', 'DELETE,TRUNCATE')
AND has_table_privilege('booking_worker', 'app.booking_mail_source', 'SELECT')
AND NOT has_any_column_privilege('booking_worker', 'app.booking_mail_source', 'INSERT,UPDATE')
AND NOT has_table_privilege('booking_worker', 'app.booking_mail_source', 'DELETE')
AND NOT has_any_column_privilege('booking_worker', 'app.customers', 'SELECT,INSERT,UPDATE')
AND NOT has_any_column_privilege('booking_worker', 'app.office_staff', 'SELECT,INSERT,UPDATE')
AND NOT has_any_column_privilege('booking_worker', 'app.reservations', 'SELECT,INSERT,UPDATE')
AND NOT has_any_column_privilege('booking_worker', 'app.booking_contacts', 'SELECT,INSERT,UPDATE')
AND has_table_privilege('booking_worker', 'app.mail_deliveries', 'SELECT')
AND (SELECT bool_and(has_column_privilege('booking_worker', 'app.mail_deliveries', col, 'UPDATE'))
        FROM unnest(ARRAY['status','dedupe_scope','request_sha256','active_attempt_id','attempt_count',
            'first_attempted_at','last_attempted_at','uncertain_since',
            'provider_name','provider_message_id','provider_replayed',
            'cancel_reason','last_error_code','river_job_id','accepted_at','finalized_at']) AS col)
AND (SELECT bool_and(NOT has_column_privilege('booking_worker', 'app.mail_deliveries', col, 'UPDATE'))
        FROM unnest(ARRAY['delivery_id','delivery_key','source_kind','source_id',
            'template_name','template_version','send_by','created_at']) AS col)
AND (SELECT bool_and(has_column_privilege('booking_worker', 'app.mail_deliveries', col, 'INSERT'))
        FROM unnest(ARRAY['delivery_id','delivery_key','source_kind','source_id',
            'template_name','template_version','send_by']) AS col)
AND (SELECT bool_and(NOT has_column_privilege('booking_worker', 'app.mail_deliveries', col, 'INSERT'))
        FROM unnest(ARRAY['status','dedupe_scope','request_sha256','active_attempt_id','attempt_count',
            'first_attempted_at','last_attempted_at','uncertain_since',
            'provider_name','provider_message_id','provider_replayed',
            'cancel_reason','last_error_code','river_job_id','created_at','accepted_at','finalized_at']) AS col)
AND NOT has_table_privilege('booking_worker', 'app.mail_deliveries', 'DELETE,TRUNCATE')
AND has_table_privilege('booking_worker', 'app.mail_delivery_recovery', 'SELECT')
AND has_table_privilege('booking_worker', 'app.mail_delivery_recovery', 'INSERT')
AND NOT has_any_column_privilege('booking_worker', 'app.mail_delivery_recovery', 'UPDATE')
AND NOT has_table_privilege('booking_worker', 'app.mail_delivery_recovery', 'DELETE,TRUNCATE')
AND NOT has_any_column_privilege('booking_app', 'app.mail_delivery_recovery', 'SELECT,INSERT,UPDATE')
AND NOT has_table_privilege('booking_app', 'app.mail_delivery_recovery', 'DELETE,TRUNCATE')
AND EXISTS (SELECT FROM pg_catalog.pg_constraint
            WHERE conrelid='app.mail_deliveries'::regclass AND contype='p'
              AND convalidated AND NOT condeferrable AND pg_get_constraintdef(oid)='PRIMARY KEY (delivery_id)')
AND EXISTS (SELECT FROM pg_catalog.pg_constraint
            WHERE conrelid='app.mail_deliveries'::regclass AND contype='u'
              AND convalidated AND NOT condeferrable AND pg_get_constraintdef(oid)='UNIQUE (delivery_key)')
AND EXISTS (SELECT FROM pg_catalog.pg_constraint
            WHERE conrelid='app.mail_delivery_recovery'::regclass AND contype='p'
              AND convalidated AND NOT condeferrable AND pg_get_constraintdef(oid)='PRIMARY KEY (decision_id)')
AND EXISTS (SELECT FROM pg_catalog.pg_index
            WHERE indexrelid=to_regclass('app.mail_delivery_recovery_closed_once')
              AND indrelid='app.mail_delivery_recovery'::regclass AND indisunique)
AND to_regclass('app.mail_deliveries_open_idx') IS NOT NULL
AND to_regclass('app.mail_deliveries_source_idx') IS NOT NULL
