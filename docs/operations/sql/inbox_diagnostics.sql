-- Consumer database. Read each view with SELECT * FROM diagnostics.<name>.
-- View owner needs SELECT on these app columns:
--   inbox(logical_consumer, event_id, stream, stream_generation, stream_sequence, applied_at)
--   inbox_subscription(logical_consumer, stream_generation, stream, durable,
--     subject_filter, start_sequence, through_sequence, pending_sequences,
--     earliest_deadline, completed_at, duration_ms, pass_count)
--   inbox_reconcile_gaps(logical_consumer, stream_generation, from_sequence,
--     to_sequence, detected_at, reason, state)
--   inbox_quarantine(quarantine_id, logical_consumer, stream, stream_generation,
--     stream_sequence, subject, event_id, failure_class, failure_code, attempt_count,
--     first_seen_at, last_seen_at, recovery_deadline, resolution_state, redrive_id)
--   inbox_recovery(quarantine_id, decision_id, action, result, recorded_at, finished_at)
CREATE OR REPLACE VIEW diagnostics.inbox_receipts WITH (security_barrier = true) AS
SELECT logical_consumer, event_id, stream, stream_generation, stream_sequence, applied_at
FROM app.inbox;

CREATE OR REPLACE VIEW diagnostics.inbox_subscription WITH (security_barrier = true) AS
SELECT
    s.logical_consumer,
    s.stream_generation,
    s.stream,
    s.durable,
    s.subject_filter,
    s.start_sequence,
    s.through_sequence,
    cardinality(s.pending_sequences) AS pending_count,
    s.earliest_deadline,
    s.completed_at,
    s.duration_ms,
    s.pass_count
FROM app.inbox_subscription AS s
ORDER BY s.logical_consumer ASC, s.stream_generation ASC;

CREATE OR REPLACE VIEW diagnostics.inbox_reconcile_gaps WITH (security_barrier = true) AS
SELECT
    g.logical_consumer,
    g.stream_generation,
    g.from_sequence,
    g.to_sequence,
    g.detected_at,
    g.reason
FROM app.inbox_reconcile_gaps AS g
WHERE g.state = 'open'
ORDER BY g.detected_at ASC;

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
    q.resolution_state,
    q.redrive_id,
    r.decision_id AS active_decision_id,
    r.action AS active_action,
    r.result AS active_result,
    r.recorded_at AS active_recorded_at
FROM app.inbox_quarantine AS q
LEFT JOIN app.inbox_recovery AS r
    ON r.quarantine_id = q.quarantine_id
    AND r.finished_at IS NULL
WHERE
    q.resolution_state NOT IN ('resolved_redriven', 'resolved_discarded')
    OR r.decision_id IS NOT NULL
ORDER BY q.first_seen_at ASC;
