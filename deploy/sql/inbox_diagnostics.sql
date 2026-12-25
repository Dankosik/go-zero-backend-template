-- Consumer database. Read each view with SELECT * FROM diagnostics.<name>.
-- View owner needs SELECT on these app columns:
--   inbox(logical_consumer, event_id, stream, stream_generation, stream_sequence, applied_at)
--   inbox_quarantine(quarantine_id, logical_consumer, stream, stream_generation,
--     stream_sequence, subject, event_id, failure_class, failure_code, attempt_count,
--     first_seen_at, last_seen_at, recovery_deadline, resolution_state)
CREATE OR REPLACE VIEW diagnostics.inbox_receipts WITH (security_barrier = true) AS
SELECT logical_consumer, event_id, stream, stream_generation, stream_sequence, applied_at
FROM app.inbox;

CREATE OR REPLACE VIEW diagnostics.inbox_quarantine WITH (security_barrier = true) AS
SELECT
    q.quarantine_id,
    q.logical_consumer,
    q.stream,
    q.stream_generation,
    q.stream_sequence,
    q.subject,
    q.event_id,
    q.failure_class,
    q.failure_code,
    q.attempt_count,
    q.first_seen_at,
    q.last_seen_at,
    q.recovery_deadline,
    q.resolution_state
FROM app.inbox_quarantine AS q
WHERE q.resolution_state NOT IN ('resolved_redriven', 'resolved_discarded')
ORDER BY q.first_seen_at ASC;
