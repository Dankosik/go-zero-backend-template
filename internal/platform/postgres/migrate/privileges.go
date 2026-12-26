package migrate

// Each check is a standalone SchemaVerifySQL entry. Keep it independent of the
// service's immutable snapshots so existing tables can adopt checks without DDL.
const runtimeRoles = `WITH roles AS (
    SELECT to_regrole(current_database() || '_app') AS login, false AS worker
    UNION ALL SELECT to_regrole(current_database() || '_worker'), true
), rights AS (
    SELECT login, worker, has_schema_privilege(login, 'app', 'USAGE')
        AND NOT has_schema_privilege(login, 'app', 'CREATE')
        AND NOT has_schema_privilege(login, 'migrations', 'USAGE,CREATE') AS scoped
    FROM roles WHERE login IS NOT NULL
)
`

// VerifyReceiptSQL requires app-only append and replay access.
const VerifyReceiptSQL = runtimeRoles + `
SELECT bool_or(NOT worker) AND bool_and(scoped
    AND NOT has_table_privilege(login, 'app.request_receipt', 'DELETE,TRUNCATE,TRIGGER,MAINTAIN')
    AND NOT has_any_column_privilege(login, 'app.request_receipt', 'UPDATE,REFERENCES')
    AND CASE WHEN worker THEN NOT has_any_column_privilege(login, 'app.request_receipt', 'SELECT,INSERT')
        ELSE has_table_privilege(login, 'app.request_receipt', 'SELECT')
         AND has_table_privilege(login, 'app.request_receipt', 'INSERT') END)
FROM rights`

// VerifySessionsSQL requires app-only session access.
const VerifySessionsSQL = runtimeRoles + `
SELECT bool_or(NOT worker) AND bool_and(scoped
    AND NOT has_table_privilege(login, 'app.identity_sessions', 'TRUNCATE,TRIGGER,MAINTAIN')
    AND NOT has_any_column_privilege(login, 'app.identity_sessions', 'REFERENCES')
    AND has_table_privilege(login, 'app.identity_sessions', 'DELETE') = (NOT worker)
    AND CASE WHEN worker THEN NOT has_any_column_privilege(login, 'app.identity_sessions', 'SELECT,INSERT,UPDATE')
        ELSE has_table_privilege(login, 'app.identity_sessions', 'SELECT')
         AND has_table_privilege(login, 'app.identity_sessions', 'INSERT')
         AND has_table_privilege(login, 'app.identity_sessions', 'UPDATE') END)
FROM rights`

// VerifyInboxSQL checks worker-only consumption and quarantine updates.
const VerifyInboxSQL = runtimeRoles + `
SELECT bool_or(worker) AND bool_and(scoped
    AND NOT has_table_privilege(login, attrelid, 'DELETE,TRUNCATE,TRIGGER,MAINTAIN')
    AND NOT has_column_privilege(login, attrelid, attnum, 'REFERENCES')
    AND has_column_privilege(login, attrelid, attnum, 'SELECT') = worker
    AND has_column_privilege(login, attrelid, attnum, 'INSERT') = worker
    AND has_column_privilege(login, attrelid, attnum, 'UPDATE') =
        (worker AND attrelid = 'app.inbox_quarantine'::regclass
            AND attname IN ('last_seen_at','attempt_count','resolution_state')))
FROM rights CROSS JOIN pg_catalog.pg_attribute
WHERE attrelid IN ('app.inbox'::regclass, 'app.inbox_quarantine'::regclass)
AND attnum > 0 AND NOT attisdropped`

// Mail privileges always include worker delivery. Choose the producer set
// explicitly, independently of the provisioned logins.
const (
	VerifyMailDeliveryOnlySQL            = runtimeRoles + ", producers(app_enqueue, worker_enqueue) AS (VALUES (false, false))" + mailRights
	VerifyMailWithAppEnqueueSQL          = runtimeRoles + ", producers(app_enqueue, worker_enqueue) AS (VALUES (true, false))" + mailRights
	VerifyMailWithWorkerEnqueueSQL       = runtimeRoles + ", producers(app_enqueue, worker_enqueue) AS (VALUES (false, true))" + mailRights
	VerifyMailWithAppAndWorkerEnqueueSQL = runtimeRoles + ", producers(app_enqueue, worker_enqueue) AS (VALUES (true, true))" + mailRights
)

const mailRights = `
SELECT bool_or(worker) AND bool_or(NOT app_enqueue OR NOT worker) AND bool_and(scoped
    AND NOT has_table_privilege(login, attrelid, 'DELETE,TRUNCATE,TRIGGER,MAINTAIN')
    AND NOT has_column_privilege(login, attrelid, attnum, 'REFERENCES')
    AND has_column_privilege(login, attrelid, attnum, 'SELECT') = worker
    AND has_column_privilege(login, attrelid, attnum, 'INSERT') =
        (CASE WHEN worker THEN worker_enqueue ELSE app_enqueue END AND attname IN (
            'delivery_id','delivery_key','source_kind','source_id','template_name','template_version','send_by'))
    AND has_column_privilege(login, attrelid, attnum, 'UPDATE') =
        (worker AND attname IN (
            'status','provider_name','provider_message_id','attempt_count','last_error_code','river_job_id','finalized_at')))
FROM rights CROSS JOIN producers CROSS JOIN pg_catalog.pg_attribute
WHERE attrelid = 'app.mail_deliveries'::regclass AND attnum > 0 AND NOT attisdropped`
