-- +goose Up
ALTER TABLE app.payments
    ADD COLUMN order_id uuid;

ALTER TABLE app.payments
    ADD CONSTRAINT payments_order_id_nonzero
    CHECK (order_id IS NULL OR order_id <> '00000000-0000-0000-0000-000000000000') NOT VALID;

GRANT SELECT (order_id) ON app.payments TO payments_app;
GRANT INSERT (order_id) ON app.payments TO payments_app;

ALTER TABLE app.payment_facts
    ADD COLUMN tenant_id uuid;

ALTER TABLE app.payment_facts
    ADD COLUMN order_id uuid;

ALTER TABLE app.payment_facts
    ADD CONSTRAINT payment_facts_tenant_id_required
    CHECK (tenant_id IS NOT NULL AND tenant_id <> '00000000-0000-0000-0000-000000000000') NOT VALID;

ALTER TABLE app.payment_facts
    ADD CONSTRAINT payment_facts_order_id_nonzero
    CHECK (order_id IS NULL OR order_id <> '00000000-0000-0000-0000-000000000000') NOT VALID;
