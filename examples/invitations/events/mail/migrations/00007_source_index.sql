-- +goose NO TRANSACTION
-- +goose Up
CREATE INDEX CONCURRENTLY IF NOT EXISTS mail_deliveries_source_idx ON app.mail_deliveries (source_kind, source_id, created_at);
