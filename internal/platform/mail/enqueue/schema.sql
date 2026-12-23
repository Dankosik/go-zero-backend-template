-- +goose Up
CREATE TABLE app.mail_deliveries (
    delivery_id uuid PRIMARY KEY CHECK (delivery_id <> '00000000-0000-0000-0000-000000000000'),
    delivery_key text NOT NULL UNIQUE CHECK (delivery_key <> '' AND char_length(delivery_key) <= 256),
    source_kind text NOT NULL CHECK (source_kind <> ''),
    source_id uuid NOT NULL CHECK (source_id <> '00000000-0000-0000-0000-000000000000'),
    template_name text NOT NULL CHECK (template_name <> ''),
    template_version bigint NOT NULL CHECK (template_version > 0),
    send_by timestamptz NOT NULL,
    status text NOT NULL DEFAULT 'pending' CHECK (status IN (
        'pending', 'dispatching', 'retryable', 'uncertain',
        'accepted', 'cancelled', 'failed_permanent', 'needs_reconciliation'
    )),
    dedupe_scope text CHECK (dedupe_scope IS NULL OR (dedupe_scope <> '' AND char_length(dedupe_scope) <= 512)),
    request_sha256 bytea CHECK (request_sha256 IS NULL OR octet_length(request_sha256) = 32),
    active_attempt_id uuid CHECK (active_attempt_id IS NULL OR active_attempt_id <> '00000000-0000-0000-0000-000000000000'),
    attempt_count bigint NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    first_attempted_at timestamptz,
    last_attempted_at timestamptz,
    uncertain_since timestamptz,
    provider_name text CHECK (provider_name IS NULL OR provider_name <> ''),
    provider_message_id text CHECK (provider_message_id IS NULL OR provider_message_id <> ''),
    provider_replayed boolean,
    cancel_reason text CHECK (cancel_reason IS NULL OR cancel_reason <> ''),
    last_error_code text CHECK (last_error_code IS NULL OR last_error_code <> ''),
    river_job_id bigint,
    created_at timestamptz NOT NULL DEFAULT now(),
    accepted_at timestamptz,
    finalized_at timestamptz,
    CHECK ((status = 'dispatching') = (active_attempt_id IS NOT NULL)),
    CHECK (status <> 'pending' OR (attempt_count = 0 AND uncertain_since IS NULL)),
    CHECK (status <> 'dispatching' OR request_sha256 IS NOT NULL),
    CHECK (status <> 'retryable' OR uncertain_since IS NULL),
    CHECK (status <> 'accepted' OR (provider_message_id IS NOT NULL AND accepted_at IS NOT NULL AND finalized_at IS NOT NULL)),
    CHECK (status <> 'cancelled' OR (cancel_reason IS NOT NULL AND finalized_at IS NOT NULL AND uncertain_since IS NULL)),
    CHECK (status <> 'failed_permanent' OR (last_error_code IS NOT NULL AND finalized_at IS NOT NULL AND uncertain_since IS NULL)),
    CHECK (status <> 'uncertain' OR uncertain_since IS NOT NULL),
    CHECK (status <> 'needs_reconciliation' OR (last_error_code IS NOT NULL AND finalized_at IS NOT NULL AND uncertain_since IS NOT NULL))
);

CREATE INDEX mail_deliveries_open_idx ON app.mail_deliveries (created_at)
    WHERE status NOT IN ('accepted', 'cancelled');
CREATE INDEX mail_deliveries_source_idx ON app.mail_deliveries (source_kind, source_id, created_at);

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
    ELSE
        EXECUTE format(
            'GRANT INSERT (delivery_id, delivery_key, source_kind, source_id, template_name, template_version, send_by) ON app.mail_deliveries TO %I',
            worker_role
        );
    END IF;
    EXECUTE format(
        'GRANT SELECT, UPDATE (status, dedupe_scope, request_sha256, active_attempt_id, attempt_count, first_attempted_at, last_attempted_at, uncertain_since, provider_name, provider_message_id, provider_replayed, cancel_reason, last_error_code, river_job_id, accepted_at, finalized_at) ON app.mail_deliveries TO %I',
        worker_role
    );
END $$;
-- +goose StatementEnd
