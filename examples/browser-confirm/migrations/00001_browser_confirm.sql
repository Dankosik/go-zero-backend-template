-- +goose Up
-- Target the schema selected by the connection search_path.
-- squawk-ignore require-table-schema
CREATE TABLE employees (
    account_id uuid PRIMARY KEY CHECK (account_id <> '00000000-0000-0000-0000-000000000000'),
    issuer text NOT NULL,
    subject text NOT NULL,
    UNIQUE (issuer, subject)
);

-- squawk-ignore require-table-schema
CREATE TABLE confirmations (
    account_id uuid NOT NULL REFERENCES employees,
    -- Match the signed 32-bit value in the confirmation contract.
    -- squawk-ignore prefer-bigint-over-int
    value integer NOT NULL
);
