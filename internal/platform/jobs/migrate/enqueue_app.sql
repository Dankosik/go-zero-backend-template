-- +goose Up
-- +goose StatementBegin
DO $$
DECLARE
    app_role text := current_database() || '_app';
BEGIN
    IF NOT has_schema_privilege(app_role, 'app', 'USAGE') THEN
        RAISE EXCEPTION 'runtime app role % lacks USAGE on app', app_role;
    END IF;
    EXECUTE format('GRANT USAGE ON SEQUENCE app.river_job_id_seq TO %I', app_role);
    EXECUTE format('GRANT EXECUTE ON FUNCTION app.river_job_state_in_bitmask(bit, app.river_job_state) TO %I', app_role);
    EXECUTE format('GRANT SELECT, INSERT (id, args, created_at, kind, max_attempts, metadata, priority, queue, scheduled_at, state, tags, unique_key, unique_states), UPDATE (kind) ON app.river_job TO %I', app_role);
END $$;
-- +goose StatementEnd
