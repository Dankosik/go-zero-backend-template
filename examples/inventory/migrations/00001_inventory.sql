-- +goose Up
CREATE TABLE app.stock_item (
    tenant_id uuid NOT NULL CHECK (tenant_id <> '00000000-0000-0000-0000-000000000000'),
    sku text NOT NULL CHECK (sku <> ''),
    available bigint NOT NULL CHECK (available >= 0),
    PRIMARY KEY (tenant_id, sku)
);

CREATE TABLE app.stock_reservation (
    tenant_id uuid NOT NULL CHECK (tenant_id <> '00000000-0000-0000-0000-000000000000'),
    reservation_id uuid NOT NULL CHECK (reservation_id <> '00000000-0000-0000-0000-000000000000'),
    order_id uuid NOT NULL CHECK (order_id <> '00000000-0000-0000-0000-000000000000'),
    principal_id uuid NOT NULL CHECK (principal_id <> '00000000-0000-0000-0000-000000000000'),
    request_key uuid NOT NULL CHECK (request_key <> '00000000-0000-0000-0000-000000000000'),
    sku text NOT NULL CHECK (sku <> ''),
    quantity bigint NOT NULL CHECK (quantity > 0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, reservation_id),
    UNIQUE (tenant_id, principal_id, request_key),
    FOREIGN KEY (tenant_id, sku) REFERENCES app.stock_item (tenant_id, sku)
);

CREATE TABLE app.stock_reservation_decision (
    tenant_id uuid NOT NULL CHECK (tenant_id <> '00000000-0000-0000-0000-000000000000'),
    reservation_id uuid NOT NULL CHECK (reservation_id <> '00000000-0000-0000-0000-000000000000'),
    principal_id uuid NOT NULL CHECK (principal_id <> '00000000-0000-0000-0000-000000000000'),
    request_key uuid NOT NULL CHECK (request_key <> '00000000-0000-0000-0000-000000000000'),
    outcome text NOT NULL CHECK (outcome IN ('confirmed', 'released')),
    reason text NOT NULL CHECK (reason <> ''),
    evidence_ref text NOT NULL CHECK (evidence_ref <> ''),
    decided_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, reservation_id),
    UNIQUE (tenant_id, principal_id, outcome, request_key),
    FOREIGN KEY (tenant_id, reservation_id) REFERENCES app.stock_reservation (tenant_id, reservation_id)
);

GRANT SELECT (tenant_id, sku, available), UPDATE (available) ON app.stock_item TO inventory_app;
GRANT SELECT (tenant_id, reservation_id, order_id, principal_id, request_key, sku, quantity, created_at),
    INSERT (tenant_id, reservation_id, order_id, principal_id, request_key, sku, quantity)
    ON app.stock_reservation TO inventory_app;
GRANT SELECT (tenant_id, reservation_id, principal_id, request_key, outcome, reason, evidence_ref, decided_at),
    INSERT (tenant_id, reservation_id, principal_id, request_key, outcome, reason, evidence_ref)
    ON app.stock_reservation_decision TO inventory_app;
