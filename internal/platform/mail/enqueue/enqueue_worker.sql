-- +goose Up
-- +goose StatementBegin
DO $$
DECLARE
    producer text := current_database() || '_worker';
BEGIN
    IF NOT has_schema_privilege(producer, 'app', 'USAGE') THEN
        RAISE EXCEPTION 'runtime producer % lacks USAGE on app', producer;
    END IF;
    EXECUTE format(
        'GRANT INSERT (delivery_id, delivery_key, source_kind, source_id, template_name, template_version, send_by) ON app.mail_deliveries TO %I',
        producer
    );
END $$;
-- +goose StatementEnd
