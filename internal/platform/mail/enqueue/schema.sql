-- +goose Up
CREATE TABLE app.mail_deliveries (
    delivery_id uuid PRIMARY KEY CHECK (delivery_id <> '00000000-0000-0000-0000-000000000000'),
    delivery_key text NOT NULL UNIQUE CHECK (delivery_key <> '' AND char_length(delivery_key) <= 256),
    source_kind text NOT NULL CHECK (source_kind <> ''),
    source_id uuid NOT NULL CHECK (source_id <> '00000000-0000-0000-0000-000000000000'),
    template_name text NOT NULL CHECK (template_name <> ''),
    template_version bigint NOT NULL CHECK (template_version > 0),
    send_by timestamptz NOT NULL,
    status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'sent', 'cancelled', 'failed')),
    provider_name text CHECK (provider_name IS NULL OR provider_name <> ''),
    provider_message_id text CHECK (provider_message_id IS NULL OR provider_message_id <> ''),
    attempt_count bigint NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    last_error_code text CHECK (last_error_code IS NULL OR last_error_code <> ''),
    river_job_id bigint,
    created_at timestamptz NOT NULL DEFAULT now(),
    finalized_at timestamptz,
    CHECK (status <> 'sent' OR (provider_name IS NOT NULL AND provider_message_id IS NOT NULL AND finalized_at IS NOT NULL)),
    CHECK (status <> 'cancelled' OR finalized_at IS NOT NULL),
    CHECK (status <> 'failed' OR (last_error_code IS NOT NULL AND finalized_at IS NOT NULL))
);

CREATE INDEX mail_deliveries_open_idx ON app.mail_deliveries (created_at)
    WHERE status = 'pending';
CREATE INDEX mail_deliveries_source_idx ON app.mail_deliveries (source_kind, source_id);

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
    IF app_oid IS NOT NULL AND EXISTS (
        SELECT FROM pg_catalog.pg_namespace n, pg_catalog.aclexplode(n.nspacl) a
        WHERE n.nspname = 'app' AND a.grantee = app_oid AND a.privilege_type = 'USAGE'
    ) THEN
        EXECUTE format(
            'GRANT INSERT (delivery_id, delivery_key, source_kind, source_id, template_name, template_version, send_by) ON app.mail_deliveries TO %I',
            app_role
        );
    END IF;
    EXECUTE format(
        'GRANT SELECT, UPDATE (status, provider_name, provider_message_id, attempt_count, last_error_code, river_job_id, finalized_at) ON app.mail_deliveries TO %I',
        worker_role
    );
END $$;
-- +goose StatementEnd
