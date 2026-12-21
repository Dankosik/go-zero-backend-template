-- +goose Up
CREATE TABLE app.order_draft (
    tenant_id uuid NOT NULL,
    draft_id uuid NOT NULL,
    principal_id uuid NOT NULL,
    idempotency_key uuid,
    product_id uuid NOT NULL,
    quantity bigint NOT NULL CHECK (quantity BETWEEN 1 AND 2147483647),
    amount_minor bigint NOT NULL CHECK (amount_minor >= 0),
    currency text NOT NULL CHECK (currency = 'USD'),
    offer_revision bigint NOT NULL CHECK (offer_revision > 0),
    revision bigint NOT NULL DEFAULT 1 CHECK (revision > 0),
    status text NOT NULL DEFAULT 'draft' CHECK (status IN ('draft', 'expired', 'cancelled')),
    expires_at timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, draft_id),
    UNIQUE (tenant_id, principal_id, idempotency_key)
);

CREATE TABLE app.draft_request (
    tenant_id uuid NOT NULL,
    principal_id uuid NOT NULL,
    operation text NOT NULL CHECK (operation = 'create_draft'),
    idempotency_key uuid NOT NULL CHECK (idempotency_key <> '00000000-0000-0000-0000-000000000000'),
    comparison_version bigint NOT NULL CHECK (comparison_version > 0),
    intent jsonb NOT NULL,
    response_version bigint NOT NULL CHECK (response_version > 0),
    http_status bigint NOT NULL CHECK (http_status = 201),
    response jsonb NOT NULL,
    draft_id uuid NOT NULL,
    event_id uuid NOT NULL UNIQUE,
    publication_job_id bigint NOT NULL UNIQUE,
    publication_binding bytea NOT NULL CHECK (octet_length(publication_binding) = 32),
    PRIMARY KEY (tenant_id, principal_id, operation, idempotency_key),
    FOREIGN KEY (tenant_id, draft_id) REFERENCES app.order_draft (tenant_id, draft_id)
);

GRANT INSERT, SELECT (tenant_id, principal_id, idempotency_key, expires_at, draft_id, revision, status),
    UPDATE (revision, status, expires_at) ON app.order_draft TO orders_app;
GRANT INSERT, SELECT ON app.draft_request TO orders_app;
GRANT SELECT (tenant_id, draft_id, status, revision, expires_at), UPDATE (status, revision)
    ON app.order_draft TO orders_worker;
GRANT SELECT (event_id, publication_job_id, publication_binding, draft_id)
    ON app.draft_request TO orders_worker;
