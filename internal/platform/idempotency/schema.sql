-- +goose Up
CREATE TABLE app.request_receipt (
    tenant_id uuid NOT NULL,
    principal_id uuid NOT NULL,
    operation text NOT NULL CHECK (operation <> ''),
    idempotency_key uuid NOT NULL CHECK (idempotency_key <> '00000000-0000-0000-0000-000000000000'),
    comparison_version integer NOT NULL CHECK (comparison_version > 0),
    intent jsonb NOT NULL,
    response_version integer NOT NULL CHECK (response_version > 0),
    http_status integer NOT NULL CHECK (http_status BETWEEN 200 AND 299),
    response jsonb NOT NULL,
    accepted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, principal_id, operation, idempotency_key)
);

GRANT SELECT, INSERT ON app.request_receipt TO __OWNER___app;
