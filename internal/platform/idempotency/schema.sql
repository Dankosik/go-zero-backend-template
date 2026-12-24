-- +goose Up
CREATE TABLE app.request_receipt (
    tenant_id uuid NOT NULL,
    principal_id uuid NOT NULL,
    operation text NOT NULL CHECK (operation <> ''),
    idempotency_key uuid NOT NULL CHECK (idempotency_key <> '00000000-0000-0000-0000-000000000000'),
    comparison_version bigint NOT NULL CHECK (comparison_version > 0),
    intent jsonb NOT NULL,
    response_version bigint NOT NULL CHECK (response_version > 0),
    http_status bigint NOT NULL CHECK (http_status BETWEEN 200 AND 299),
    response jsonb NOT NULL,
    accepted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, principal_id, operation, idempotency_key)
);

-- +goose StatementBegin
DO $$
DECLARE
    app_role text := current_database() || '_app';
    app_oid regrole := to_regrole(quote_ident(app_role));
BEGIN
    IF app_oid IS NULL OR NOT EXISTS (
        SELECT FROM pg_catalog.pg_namespace n, pg_catalog.aclexplode(n.nspacl) a
        WHERE n.nspname = 'app' AND a.grantee = app_oid AND a.privilege_type = 'USAGE'
    ) THEN
        RAISE EXCEPTION 'runtime app role % lacks USAGE on app', app_role;
    END IF;
    EXECUTE format('GRANT SELECT, INSERT ON app.request_receipt TO %I', app_role);
END $$;
-- +goose StatementEnd
