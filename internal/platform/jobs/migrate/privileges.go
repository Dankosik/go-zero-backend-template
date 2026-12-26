package jobsmigrate

// VerifyWorkerOnlySQL checks that only the worker login has River access.
// The application login may exist without River access. Choose this or
// VerifyWorkerWithAppEnqueueSQL as the River check in migrate.Options.SchemaVerifySQL.
const VerifyWorkerOnlySQL = "WITH profile(app_enqueue) AS (VALUES (false))" + verifyPrivileges

// VerifyWorkerWithAppEnqueueSQL checks worker access and requires the
// application login to have enqueue-only River access. Use it in place
// of VerifyWorkerOnlySQL when the application enqueues River jobs.
const VerifyWorkerWithAppEnqueueSQL = "WITH profile(app_enqueue) AS (VALUES (true))" + verifyPrivileges

const verifyPrivileges = `,
roles AS (
    SELECT (current_database() || '_worker')::regrole AS login, true AS worker, true AS enqueue
    UNION ALL
    SELECT to_regrole(current_database() || '_app'), false, app_enqueue FROM profile
)
SELECT bool_and(CASE WHEN login IS NULL THEN NOT enqueue ELSE
    has_schema_privilege(login, 'app', 'USAGE')
    AND NOT has_schema_privilege(login, 'app', 'CREATE')
    AND NOT has_schema_privilege(login, 'migrations', 'USAGE,CREATE')
    AND has_sequence_privilege(login, 'app.river_job_id_seq', 'USAGE') = enqueue
    AND NOT has_sequence_privilege(login, 'app.river_job_id_seq', 'SELECT,UPDATE')
    AND has_function_privilege(login, 'app.river_job_state_in_bitmask(bit, app.river_job_state)', 'EXECUTE') = enqueue
    AND NOT has_table_privilege(login, attrelid, 'TRIGGER,TRUNCATE,MAINTAIN')
    AND NOT has_column_privilege(login, attrelid, attnum, 'REFERENCES')
    AND has_table_privilege(login, attrelid, 'DELETE') = (worker AND attrelid <> 'app.river_migration'::regclass)
    AND has_column_privilege(login, attrelid, attnum, 'SELECT') = CASE attrelid
        WHEN 'app.river_job'::regclass THEN enqueue
        WHEN 'app.river_migration'::regclass THEN false
        ELSE worker END
    AND has_column_privilege(login, attrelid, attnum, 'INSERT') = CASE attrelid
        WHEN 'app.river_job'::regclass THEN enqueue AND attname IN (
            'id','args','created_at','kind','max_attempts','metadata','priority','queue','scheduled_at',
            'state','tags','unique_key','unique_states')
        WHEN 'app.river_queue'::regclass THEN worker
        WHEN 'app.river_leader'::regclass THEN worker AND attname IN ('leader_id','elected_at','expires_at')
        ELSE false END
    AND has_column_privilege(login, attrelid, attnum, 'UPDATE') = CASE attrelid
        WHEN 'app.river_job'::regclass THEN (enqueue AND attname = 'kind') OR (worker AND attname IN (
            'attempt','attempted_at','attempted_by','errors','finalized_at','max_attempts','metadata','scheduled_at','state'))
        WHEN 'app.river_queue'::regclass THEN worker AND attname = 'updated_at'
        WHEN 'app.river_leader'::regclass THEN worker AND attname = 'expires_at'
        ELSE false END
END)
FROM roles CROSS JOIN pg_catalog.pg_attribute
WHERE attrelid IN ('app.river_job'::regclass, 'app.river_queue'::regclass,
                   'app.river_leader'::regclass, 'app.river_migration'::regclass)
AND attnum > 0 AND NOT attisdropped`
