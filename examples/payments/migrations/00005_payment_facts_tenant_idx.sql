-- +goose NO TRANSACTION
-- +goose Up
CREATE INDEX CONCURRENTLY IF NOT EXISTS payment_facts_tenant_reservation_idx
    ON app.payment_facts (tenant_id, reservation_id, decided_at);
