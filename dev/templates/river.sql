-- +goose Up
GRANT USAGE ON SEQUENCE app.river_job_id_seq TO __APP__, __OWNER___worker;
GRANT EXECUTE ON FUNCTION app.river_job_state_in_bitmask(bit, app.river_job_state) TO __APP__, __OWNER___worker;
GRANT SELECT, INSERT (id, args, created_at, kind, max_attempts, metadata, priority, queue, scheduled_at, state, tags, unique_key, unique_states), UPDATE (kind)
    ON app.river_job TO __APP__, __OWNER___worker;
GRANT DELETE, UPDATE (attempt, attempted_at, attempted_by, errors, finalized_at, max_attempts, metadata, scheduled_at, state)
    ON app.river_job TO __OWNER___worker;
GRANT SELECT, INSERT, UPDATE (updated_at), DELETE ON app.river_queue TO __OWNER___worker;
GRANT SELECT, INSERT (leader_id, elected_at, expires_at), UPDATE (expires_at), DELETE ON app.river_leader TO __OWNER___worker;
