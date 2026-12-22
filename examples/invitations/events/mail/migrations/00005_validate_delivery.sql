-- +goose Up
ALTER TABLE app.mail_deliveries VALIDATE CONSTRAINT mail_reconciliation_evidence;
