-- +goose Up
GRANT SELECT (last_error_code) ON app.payments TO payments_app;
