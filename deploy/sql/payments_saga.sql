-- Read with SELECT * FROM diagnostics.payments_saga
-- WHERE tenant_id = $1 AND reservation_id = $2 AND order_id = $3.
-- Backlog: SELECT count(*), max(overdue_for) FROM diagnostics.payments_saga
-- WHERE overdue_for IS NOT NULL;
-- The view owner needs SELECT on these app columns:
--   payments(tenant_id, reservation_id, order_id, payment_id, status, created_at,
--     dispatch_count, inquiry_count, uncertain_since, pay_by, river_job_id, outcome_event_id, last_error_code)
--   payment_facts(tenant_id, reservation_id, order_id, payment_id, event_id, outcome, evidence_source)
--   river_job(id, kind, queue, state, attempt, max_attempts, args, metadata)
CREATE OR REPLACE VIEW diagnostics.payments_saga WITH (security_barrier = true) AS
SELECT
    p.tenant_id,
    p.reservation_id,
    p.order_id,
    p.payment_id,
    p.status,
    p.created_at,
    p.dispatch_count,
    p.inquiry_count,
    p.uncertain_since,
    p.pay_by,
    pj.id AS payment_job_id,
    pj.state::text AS payment_job_state,
    pj.attempt AS payment_job_attempt,
    pj.max_attempts AS payment_job_max_attempts,
    CASE WHEN pj.metadata ->> 'op_ref' ~ '^[0-9a-f]{16}$' THEN pj.metadata ->> 'op_ref' END AS op_ref,
    p.outcome_event_id,
    f.event_id AS fact_event_id,
    f.outcome AS fact_outcome,
    f.evidence_source AS fact_evidence_source,
    oj.id AS outbox_job_id,
    oj.state::text AS outbox_job_state,
    CASE WHEN oj.metadata -> 'publication' ->> 'stream' = 'PAYMENTS' THEN 'PAYMENTS' END AS outbox_stream,
    CASE
        WHEN oj.metadata -> 'publication' ->> 'sequence' ~ '^[1-9][0-9]*$'
            THEN oj.metadata -> 'publication' ->> 'sequence'
    END AS outbox_sequence,
    CASE WHEN p.status IN ('uncertain', 'processing') AND p.pay_by <= now()
        THEN now() - p.pay_by END AS overdue_for,
    p.last_error_code IS NOT DISTINCT FROM 'payment_review' AS needs_review
FROM app.payments AS p
-- Before the first attempt use the newest matching job. Once the worker
-- records an ID, a later enqueue must never stand in for a pruned job.
LEFT JOIN LATERAL (
    SELECT j.id, j.state, j.attempt, j.max_attempts, j.metadata
    FROM app.river_job AS j
    WHERE j.kind = 'payment_settle_v1' AND j.queue = 'payments'
        AND (p.river_job_id IS NULL OR j.id = p.river_job_id)
        AND j.args @> jsonb_build_object('payment_id', p.payment_id::text)
    ORDER BY j.id DESC
    LIMIT 1
) AS pj ON true
LEFT JOIN app.payment_facts AS f
    ON f.payment_id = p.payment_id AND f.tenant_id = p.tenant_id
    AND f.reservation_id = p.reservation_id AND f.order_id = p.order_id
LEFT JOIN app.river_job AS oj
    ON oj.kind = 'publish_event_v1' AND oj.queue = 'publish'
    AND oj.args ->> 'event_id' = p.outcome_event_id::text;
