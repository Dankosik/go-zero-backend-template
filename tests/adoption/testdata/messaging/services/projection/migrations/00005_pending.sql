-- +goose NO TRANSACTION
-- +goose Up
CREATE INDEX CONCURRENTLY projection_changes_pending
    ON app.projection_changes (logical_consumer, received_at)
    WHERE status='pending';
