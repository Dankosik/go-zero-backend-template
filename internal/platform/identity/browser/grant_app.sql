-- +goose Up
-- +goose StatementBegin
DO $$
DECLARE
    app_role text := current_database() || '_app';
BEGIN
    IF NOT has_schema_privilege(app_role, 'app', 'USAGE') THEN
        RAISE EXCEPTION 'runtime app role % lacks USAGE on app', app_role;
    END IF;
    EXECUTE format('GRANT SELECT, INSERT, UPDATE, DELETE ON app.identity_sessions TO %I', app_role);
END $$;
-- +goose StatementEnd
