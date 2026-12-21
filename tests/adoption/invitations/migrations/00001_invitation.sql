-- +goose Up
CREATE TABLE app.invitation (
    id uuid PRIMARY KEY,
    tenant_id text NOT NULL,
    principal_id text NOT NULL,
    request_key uuid NOT NULL,
    email text NOT NULL,
    UNIQUE (tenant_id, principal_id, request_key)
);

GRANT INSERT (id, tenant_id, principal_id, request_key, email) ON app.invitation TO invitations_app;
GRANT SELECT (id, email, tenant_id, principal_id) ON app.invitation TO invitations_app;
