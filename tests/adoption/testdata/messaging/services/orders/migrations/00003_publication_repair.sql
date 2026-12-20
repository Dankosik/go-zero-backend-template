-- +goose Up
CREATE TABLE app.publication_repair (
    approval_id uuid PRIMARY KEY,
    job_id bigint NOT NULL CHECK (job_id > 0),
    event_id uuid NOT NULL,
    binding bytea NOT NULL CHECK (octet_length(binding) = 32),
    prior_state text NOT NULL CHECK (prior_state IN ('discarded', 'cancelled')),
    attempt bigint NOT NULL CHECK (attempt >= 0),
    actor text NOT NULL CHECK (btrim(actor) <> ''),
    action text NOT NULL CHECK (action IN ('inspect', 'retry', 'dispose')),
    reason text NOT NULL CHECK (btrim(reason) <> ''),
    dependent_outcome text NOT NULL,
    stream_created_at timestamptz NOT NULL,
    first_seq numeric(20,0) NOT NULL,
    last_seq numeric(20,0) NOT NULL,
    accepted_seq numeric(20,0) NOT NULL CHECK (accepted_seq >= 0),
    confirmed_metadata boolean NOT NULL,
    decided_at timestamptz NOT NULL DEFAULT now(),
    CHECK (action = 'inspect' OR btrim(dependent_outcome) <> ''),
    CHECK (action <> 'retry' OR (accepted_seq = 0 AND NOT confirmed_metadata))
);

CREATE UNIQUE INDEX publication_disposed_once ON app.publication_repair(job_id) WHERE action = 'dispose';
GRANT SELECT, INSERT ON app.publication_repair TO orders_worker;
GRANT SELECT (job_id, action) ON app.publication_repair TO orders_app;
