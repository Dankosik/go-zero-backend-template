-- +goose Up
ALTER TABLE app.mail_deliveries VALIDATE CONSTRAINT mail_pending_invariant;
