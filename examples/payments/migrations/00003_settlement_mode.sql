-- +goose Up
CREATE TABLE app.settlement_mode (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    mode text NOT NULL CHECK (mode IN ('local', 'events'))
);

GRANT SELECT ON app.settlement_mode TO payments_worker;
