-- +goose Up
-- Schema-agnostic template: products qualify or target via search_path.
-- squawk-ignore require-table-schema
CREATE TABLE identity_sessions (
    cookie_hash bytea PRIMARY KEY,
    account_id uuid NOT NULL CHECK (account_id <> '00000000-0000-0000-0000-000000000000'),
    issuer text NOT NULL,
    client_id text NOT NULL,
    subject text NOT NULL,
    sid text NOT NULL,
    idle_until timestamptz NOT NULL,
    absolute_until timestamptz NOT NULL
);

REVOKE ALL ON identity_sessions FROM PUBLIC;
CREATE INDEX identity_sessions_logout ON identity_sessions (issuer, client_id, sid);
