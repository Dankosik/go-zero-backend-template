-- Read-only River leader and queue backlog diagnostics.
-- Minimum privileges:
--   SELECT (expires_at) ON app.river_leader
--   SELECT (id, queue, kind, state, attempt, max_attempts,
--           scheduled_at, attempted_at, finalized_at, metadata, errors)
--   ON app.river_job.
-- Does not select river_job.args or leak payloads.
SELECT
    coalesce(bool_or(l.expires_at > now()), false) AS leader_present,
    max(l.expires_at) AS leader_expires_at
FROM app.river_leader AS l;

SELECT
    j.queue,
    j.kind,
    j.state::text AS job_state,
    count(*) AS job_count,
    max(now() - j.scheduled_at) FILTER (WHERE j.scheduled_at <= now()) AS oldest_due,
    max(now() - j.attempted_at) FILTER (WHERE j.state = 'running') AS longest_running
FROM app.river_job AS j
WHERE j.state <> 'completed'
GROUP BY j.queue, j.kind, j.state
ORDER BY j.queue, j.kind, j.state;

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
    j.metadata ->> 'op_ref' AS op_ref,
    (
        SELECT e ->> 'error'
        FROM unnest(j.errors) WITH ORDINALITY AS t (e, ord)
        ORDER BY t.ord DESC
        LIMIT 1
    ) AS last_error
FROM app.river_job AS j
WHERE j.state <> 'completed'
ORDER BY j.scheduled_at ASC, j.id ASC
LIMIT 100;
