-- +goose Up
ALTER TABLE app.mail_deliveries ADD CONSTRAINT mail_pending_invariant
    CHECK (status <> 'pending' OR (attempt_count = 0 AND uncertain_since IS NULL)) NOT VALID;
