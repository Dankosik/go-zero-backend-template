-- Read each view with SELECT * FROM diagnostics.<name>.
-- View owner needs SELECT on these app columns:
--   river_leader(expires_at)
--   river_job(id, queue, kind, state, attempt, max_attempts,
--     scheduled_at, attempted_at, finalized_at, metadata)
CREATE OR REPLACE VIEW diagnostics.river_leader WITH (security_barrier = true) AS
SELECT
    coalesce(bool_or(l.expires_at > now()), false) AS leader_present,
    max(l.expires_at) AS leader_expires_at
FROM app.river_leader AS l;

CREATE OR REPLACE VIEW diagnostics.river_backlog WITH (security_barrier = true) AS
SELECT
    j.queue,
    j.kind,
    j.state::text AS job_state,
    count(*) AS job_count,
    max(now() - j.scheduled_at) FILTER (
        WHERE j.state IN ('available', 'retryable', 'scheduled') AND j.scheduled_at <= now()
    ) AS oldest_due,
    max(now() - j.attempted_at) FILTER (WHERE j.state = 'running') AS longest_running
FROM app.river_job AS j
WHERE j.state <> 'completed'
GROUP BY j.queue, j.kind, j.state
ORDER BY j.queue, j.kind, j.state;

CREATE OR REPLACE VIEW diagnostics.river_jobs WITH (security_barrier = true) AS
SELECT
    j.id AS job_id,
    j.queue,
    j.kind,
    j.state::text AS job_state,
    j.attempt,
    j.max_attempts,
    j.scheduled_at,
    j.attempted_at,
    j.finalized_at,
    CASE WHEN j.metadata ->> 'op_ref' ~ '^[0-9a-f]{16}$' THEN j.metadata ->> 'op_ref' END AS op_ref
FROM app.river_job AS j
WHERE j.state <> 'completed'
ORDER BY j.scheduled_at ASC, j.id ASC;
