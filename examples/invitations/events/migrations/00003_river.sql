-- +goose Up
GRANT USAGE ON SEQUENCE app.river_job_id_seq TO invitations_app, invitations_worker;
GRANT EXECUTE ON FUNCTION app.river_job_state_in_bitmask(bit, app.river_job_state) TO invitations_app, invitations_worker;
GRANT SELECT, INSERT (id, args, created_at, kind, max_attempts, metadata, priority, queue, scheduled_at, state, tags, unique_key, unique_states), UPDATE (kind)
    ON app.river_job TO invitations_app, invitations_worker;
GRANT DELETE, UPDATE (attempt, attempted_at, attempted_by, errors, finalized_at, max_attempts, metadata, scheduled_at, state)
    ON app.river_job TO invitations_worker;
GRANT SELECT, INSERT, UPDATE (updated_at), DELETE ON app.river_queue TO invitations_worker;
GRANT SELECT, INSERT (leader_id, elected_at, expires_at), UPDATE (expires_at), DELETE ON app.river_leader TO invitations_worker;
CREATE TABLE app.outbox_publication (
    job_id bigint PRIMARY KEY,
    event_id uuid NOT NULL UNIQUE,
    binding bytea NOT NULL CHECK (octet_length(binding) = 32)
);

GRANT INSERT (job_id, event_id, binding) ON app.outbox_publication TO invitations_app;
GRANT SELECT (job_id, event_id, binding) ON app.outbox_publication TO invitations_worker;
