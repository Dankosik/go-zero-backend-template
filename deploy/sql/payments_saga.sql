-- Read with SELECT * FROM diagnostics.payments_saga
-- WHERE tenant_id = $1 AND reservation_id = $2 AND order_id = $3.
-- The view owner needs SELECT on these app columns:
--   payments(tenant_id, reservation_id, order_id, payment_id, status, created_at,
--     dispatch_count, inquiry_count, uncertain_since, pay_by, river_job_id, outcome_event_id)
--   payment_facts(tenant_id, reservation_id, order_id, payment_id, event_id, outcome, evidence_source)
--   outbox_publication(job_id, event_id)
--   river_job(id, kind, queue, state, attempt, max_attempts, metadata)
-- Use payment-recover inspect for unbound jobs, had_uncertain and recovery eligibility.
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
    p.river_job_id AS payment_job_id,
    pj.state::text AS payment_job_state,
    pj.attempt AS payment_job_attempt,
    pj.max_attempts AS payment_job_max_attempts,
    CASE WHEN pj.metadata ->> 'op_ref' ~ '^[0-9a-f]{16}$' THEN pj.metadata ->> 'op_ref' END AS op_ref,
    p.outcome_event_id,
    f.event_id AS fact_event_id,
    f.outcome AS fact_outcome,
    f.evidence_source AS fact_evidence_source,
    o.job_id AS outbox_job_id,
    oj.state::text AS outbox_job_state,
    CASE WHEN oj.metadata -> 'publication' ->> 'stream' = 'PAYMENTS' THEN 'PAYMENTS' END AS outbox_stream,
    CASE
        WHEN oj.metadata -> 'publication' ->> 'sequence' ~ '^[1-9][0-9]*$'
            THEN oj.metadata -> 'publication' ->> 'sequence'
    END AS outbox_sequence
FROM app.payments AS p
LEFT JOIN app.river_job AS pj
    ON pj.id = p.river_job_id AND pj.kind = 'payment_settle_v1' AND pj.queue = 'payments'
LEFT JOIN app.payment_facts AS f
    ON f.payment_id = p.payment_id AND f.tenant_id = p.tenant_id
    AND f.reservation_id = p.reservation_id AND f.order_id = p.order_id
LEFT JOIN app.outbox_publication AS o ON o.event_id = p.outcome_event_id
LEFT JOIN app.river_job AS oj
    ON oj.id = o.job_id AND oj.kind = 'publish_event_v1' AND oj.queue = 'publish';
