-- Read-only Inbox reconciliation coverage, unverified gaps, and open quarantine cases.
--
-- Minimum privileges:
--   SELECT ON app.inbox_subscription, app.inbox_reconcile_gaps, app.inbox_recovery
--   SELECT (quarantine_id, logical_consumer, stream, stream_generation, stream_sequence,
--           subject, payload_sha256, event_id, failure_class, failure_code,
--           first_seen_at, last_seen_at, attempt_count, recovery_deadline,
--           resolution_state, redrive_id) ON app.inbox_quarantine.
-- Never selects original_headers or original_payload.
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
