-- Read-only Payments Saga diagnostics (Payments database).
-- Surfaces payments that are still open (holding a reservation) or settled
-- without a payment fact, without an Outbox publication binding, or with an
-- uncompleted or unconfirmed Outbox River job.
--
-- Minimum privileges:
--   SELECT (payment_id, tenant_id, reservation_id, order_id, status, dedupe_scope,
--           dispatch_count, inquiry_count, uncertain_since, first_dispatched_at,
--           last_dispatched_at, last_inquired_at, pay_by, provider_name,
--           provider_charge_id, decline_code, evidence_source, outcome_event_id,
--           last_error_code, river_job_id, created_at, finalized_at) ON app.payments
--   SELECT (event_id, payment_id, outcome, evidence_source, decided_at) ON app.payment_facts
--   SELECT (job_id, event_id) ON app.outbox_publication
--   SELECT (id, state, attempt, max_attempts, kind, queue, args, metadata) ON app.river_job.
-- Never selects payment_token or river_job.args.
SELECT
    p.payment_id,
    p.tenant_id,
    p.reservation_id,
    p.order_id,
    p.status,
    (
        p.status IN ('dispatching', 'reconciling', 'uncertain', 'processing', 'needs_reconciliation')
        OR p.uncertain_since IS NOT NULL
        OR p.provider_charge_id IS NOT NULL
    ) AS had_uncertain,
    p.dedupe_scope,
    p.dispatch_count,
    p.inquiry_count,
    p.uncertain_since,
    p.last_dispatched_at,
    p.last_inquired_at,
    p.pay_by,
    p.provider_name,
    p.provider_charge_id,
    p.last_error_code,
    p.outcome_event_id,
    f.outcome AS fact_outcome,
    f.evidence_source AS fact_evidence_source,
    pj.id AS payment_job_id,
    pj.state::text AS payment_job_state,
    pj.attempt AS payment_job_attempt,
    pj.max_attempts AS payment_job_max_attempts,
    o.job_id AS outbox_job_id,
    oj.state::text AS outbox_job_state,
    oj.metadata -> 'publication' ->> 'stream' AS outbox_stream,
    oj.metadata -> 'publication' ->> 'sequence' AS outbox_sequence,
    pj.metadata ->> 'op_ref' AS op_ref
FROM app.payments AS p
LEFT JOIN app.payment_facts AS f ON f.payment_id = p.payment_id
LEFT JOIN app.outbox_publication AS o ON o.event_id = p.outcome_event_id
LEFT JOIN app.river_job AS oj ON oj.id = o.job_id
LEFT JOIN LATERAL (
    SELECT
        rj.id,
        rj.state,
        rj.attempt,
        rj.max_attempts,
        rj.metadata
    FROM app.river_job AS rj
    WHERE
        (p.river_job_id IS NOT NULL AND rj.id = p.river_job_id)
        OR (
            p.river_job_id IS NULL
            AND rj.kind = 'payment_settle_v1'
            AND rj.queue = 'payments'
            AND rj.args @> jsonb_build_object('payment_id', p.payment_id::text)
        )
    ORDER BY rj.id DESC
    LIMIT 1
) AS pj ON true
WHERE
    p.status NOT IN ('succeeded', 'declined')
    OR f.event_id IS NULL
    OR o.job_id IS NULL
    OR (
        oj.id IS NOT NULL
        AND (
            oj.state <> 'completed'
            OR coalesce(oj.metadata -> 'publication' ->> 'stream', '') = ''
            OR coalesce((oj.metadata -> 'publication' ->> 'sequence')::bigint, 0) <= 0
        )
    )
ORDER BY p.created_at ASC;
