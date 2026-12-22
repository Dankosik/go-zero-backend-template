-- +goose Up
ALTER TABLE app.payments VALIDATE CONSTRAINT payments_order_id_nonzero;
ALTER TABLE app.payment_facts VALIDATE CONSTRAINT payment_facts_order_id_nonzero;
