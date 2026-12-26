-- Retained Orders publications requiring attention. A pruned job has no row here.
-- Read with SELECT * FROM diagnostics.outbox_orders.
-- View owner needs SELECT on these app columns:
--   draft_request(publication_job_id, event_id)
--   river_job(id, queue, kind, state, attempt, max_attempts, created_at,
--     scheduled_at, attempted_at, finalized_at, metadata)
CREATE OR REPLACE VIEW diagnostics.outbox_orders WITH (security_barrier = true) AS
SELECT
    j.id AS job_id,
    p.event_id,
    j.state::text AS job_state,
    j.attempt,
    j.max_attempts,
    j.created_at,
    j.scheduled_at,
    j.attempted_at,
    j.finalized_at,
    CASE WHEN j.metadata ->> 'op_ref' ~ '^[0-9a-f]{16}$' THEN j.metadata ->> 'op_ref' END AS op_ref,
    j.metadata -> 'publication' ->> 'stream' AS published_stream,
    j.metadata -> 'publication' ->> 'sequence' AS published_sequence,
    j.metadata -> 'publication' ->> 'duplicate' AS published_duplicate
FROM app.river_job AS j
JOIN app.draft_request AS p ON p.publication_job_id = j.id
WHERE
    j.queue = 'publish'
    AND j.kind = 'publish_event_v1'
    AND (
        j.state <> 'completed'
        OR j.metadata -> 'publication' ->> 'stream' IS DISTINCT FROM 'ORDERS'
        OR coalesce(j.metadata -> 'publication' ->> 'sequence', '') !~ '^[1-9][0-9]*$'
    )
ORDER BY j.created_at, j.id;
