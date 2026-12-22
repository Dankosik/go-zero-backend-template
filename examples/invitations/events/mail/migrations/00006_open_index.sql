-- +goose NO TRANSACTION
-- +goose Up
CREATE INDEX CONCURRENTLY IF NOT EXISTS mail_deliveries_open_idx ON app.mail_deliveries (created_at)
    WHERE status NOT IN ('accepted', 'cancelled');
