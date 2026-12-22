-- +goose NO TRANSACTION
-- +goose Up
CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS payments_reservation_unique_idx
    ON app.payments (tenant_id, reservation_id);
