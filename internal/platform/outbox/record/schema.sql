-- +goose Up
CREATE TABLE app.outbox_publication (
    job_id bigint PRIMARY KEY,
    event_id uuid NOT NULL UNIQUE,
    binding bytea NOT NULL CHECK (octet_length(binding) = 32)
);

GRANT INSERT (job_id, event_id, binding) ON app.outbox_publication TO __APP__;
GRANT SELECT (job_id, event_id, binding) ON app.outbox_publication TO __OWNER___worker;
