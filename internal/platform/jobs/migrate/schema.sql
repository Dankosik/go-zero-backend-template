-- +goose Up
-- +goose StatementBegin
DO $$
DECLARE
    app_role text := current_database() || '_app';
    worker_role text := current_database() || '_worker';
    app_oid regrole := to_regrole(quote_ident(app_role));
    worker_oid regrole := to_regrole(quote_ident(worker_role));
BEGIN
    IF worker_oid IS NULL OR NOT EXISTS (
        SELECT FROM pg_catalog.pg_namespace n, pg_catalog.aclexplode(n.nspacl) a
        WHERE n.nspname = 'app' AND a.grantee = worker_oid AND a.privilege_type = 'USAGE'
    ) THEN
        RAISE EXCEPTION 'runtime worker role % lacks USAGE on app', worker_role;
    END IF;
    EXECUTE format('GRANT USAGE ON SEQUENCE app.river_job_id_seq TO %I', worker_role);
    EXECUTE format('GRANT EXECUTE ON FUNCTION app.river_job_state_in_bitmask(bit, app.river_job_state) TO %I', worker_role);
    EXECUTE format('GRANT SELECT, INSERT (id, args, created_at, kind, max_attempts, metadata, priority, queue, scheduled_at, state, tags, unique_key, unique_states), UPDATE (kind) ON app.river_job TO %I', worker_role);
    EXECUTE format('GRANT DELETE, UPDATE (attempt, attempted_at, attempted_by, errors, finalized_at, max_attempts, metadata, scheduled_at, state) ON app.river_job TO %I', worker_role);
    EXECUTE format('GRANT SELECT, INSERT, UPDATE (updated_at), DELETE ON app.river_queue TO %I', worker_role);
    EXECUTE format('GRANT SELECT, INSERT (leader_id, elected_at, expires_at), UPDATE (expires_at), DELETE ON app.river_leader TO %I', worker_role);
    IF app_oid IS NOT NULL AND EXISTS (
        SELECT FROM pg_catalog.pg_namespace n, pg_catalog.aclexplode(n.nspacl) a
        WHERE n.nspname = 'app' AND a.grantee = app_oid AND a.privilege_type = 'USAGE'
    ) THEN
        EXECUTE format('GRANT USAGE ON SEQUENCE app.river_job_id_seq TO %I', app_role);
        EXECUTE format('GRANT EXECUTE ON FUNCTION app.river_job_state_in_bitmask(bit, app.river_job_state) TO %I', app_role);
        EXECUTE format('GRANT SELECT, INSERT (id, args, created_at, kind, max_attempts, metadata, priority, queue, scheduled_at, state, tags, unique_key, unique_states), UPDATE (kind) ON app.river_job TO %I', app_role);
    END IF;
END $$;
-- +goose StatementEnd
