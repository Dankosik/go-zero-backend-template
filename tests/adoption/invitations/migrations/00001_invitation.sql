-- +goose Up
CREATE TABLE app.invitation (
    id uuid PRIMARY KEY CHECK (id <> '00000000-0000-0000-0000-000000000000'),
    tenant_id text NOT NULL CHECK (tenant_id <> ''),
    principal_id text NOT NULL CHECK (principal_id <> ''),
    request_key uuid NOT NULL CHECK (request_key <> '00000000-0000-0000-0000-000000000000'),
    email text NOT NULL CHECK (email <> ''),
    UNIQUE (tenant_id, principal_id, request_key)
);

GRANT INSERT (id, tenant_id, principal_id, request_key, email) ON app.invitation TO invitations_app;
GRANT SELECT (id, email, tenant_id, principal_id) ON app.invitation TO invitations_app;
