-- Read-only Outbox publication backlog (producer database).
-- Shows every retained publication whose River publish job is not completed
-- with a confirmed JetStream stream and positive sequence.
-- River retains cancelled and discarded jobs indefinitely (-1) and prunes only
-- completed jobs after CompletedJobRetentionPeriod, so completed and pruned
-- publications do not produce false positives.
--
-- Minimum privileges:
--   SELECT (job_id, event_id) ON app.outbox_publication
--   SELECT (id, queue, kind, state, attempt, max_attempts, created_at,
--           scheduled_at, attempted_at, finalized_at, metadata, errors)
--   ON app.river_job.
-- Does not select river_job.args or raw event payloads.
SELECT
    p.job_id,
    p.event_id,
    j.state::text AS job_state,
    j.attempt,
    j.max_attempts,
    j.created_at,
    j.scheduled_at,
    j.attempted_at,
    j.finalized_at,
    j.metadata ->> 'op_ref' AS op_ref,
    j.metadata -> 'publication' ->> 'stream' AS published_stream,
    j.metadata -> 'publication' ->> 'sequence' AS published_sequence,
    j.metadata -> 'publication' ->> 'duplicate' AS published_duplicate,
    (
        SELECT e ->> 'error'
        FROM unnest(j.errors) WITH ORDINALITY AS t (e, ord)
        ORDER BY t.ord DESC
        LIMIT 1
    ) AS last_error
FROM app.river_job AS j
INNER JOIN app.outbox_publication AS p ON p.job_id = j.id
WHERE
    j.queue = 'publish'
    AND j.kind = 'publish_event_v1'
    AND (
        j.state <> 'completed'
        OR coalesce(j.metadata -> 'publication' ->> 'stream', '') = ''
        OR coalesce((j.metadata -> 'publication' ->> 'sequence')::bigint, 0) <= 0
    )
ORDER BY j.created_at ASC, p.job_id ASC;
