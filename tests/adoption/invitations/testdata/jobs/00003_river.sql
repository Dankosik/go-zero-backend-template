-- +goose Up
GRANT USAGE ON SEQUENCE app.river_job_id_seq TO invitations_app, invitations_worker;
GRANT EXECUTE ON FUNCTION app.river_job_state_in_bitmask(bit, app.river_job_state) TO invitations_app, invitations_worker;
GRANT SELECT, INSERT (id, args, created_at, kind, max_attempts, metadata, priority, queue, scheduled_at, state, tags, unique_key, unique_states), UPDATE (kind)
    ON app.river_job TO invitations_app, invitations_worker;
GRANT DELETE, UPDATE (attempt, attempted_at, attempted_by, errors, finalized_at, max_attempts, metadata, scheduled_at, state)
    ON app.river_job TO invitations_worker;
GRANT SELECT, INSERT, UPDATE (updated_at), DELETE ON app.river_queue TO invitations_worker;
GRANT SELECT, INSERT (leader_id, elected_at, expires_at), UPDATE (expires_at), DELETE ON app.river_leader TO invitations_worker;

CREATE TABLE app.invitation_dispatch (
    invitation_id uuid PRIMARY KEY REFERENCES app.invitations (id),
    prepare_by timestamptz NOT NULL DEFAULT (now() + interval '24 hours'),
    prepared_at timestamptz CHECK (prepared_at < prepare_by),
    cancelled_at timestamptz,
    CHECK (prepared_at IS NULL OR cancelled_at IS NULL)
);
GRANT INSERT (invitation_id) ON app.invitation_dispatch TO invitations_app;
GRANT SELECT, UPDATE (prepared_at, cancelled_at) ON app.invitation_dispatch TO invitations_worker;

CREATE VIEW app.dispatch_access AS SELECT id, access_revoked FROM app.invitations FOR SHARE;
GRANT SELECT ON app.dispatch_access TO invitations_worker;
