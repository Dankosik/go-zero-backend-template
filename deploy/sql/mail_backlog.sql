-- Read-only Mail delivery backlog including stranded dispatching rows
-- (even when uncertain_since IS NULL) and optional mandatory expired notices.
--
-- Usage for products with mandatory notices (for example appointment_cancellation):
--   BEGIN TRANSACTION READ ONLY;
--   SET LOCAL app.mandatory_mail_source_kinds = 'appointment_cancellation';
--   SELECT * FROM diagnostics.mail_backlog;
--   COMMIT;
--
-- View owner needs SELECT on these app columns:
--   mail_deliveries(delivery_id, source_kind, source_id, status, cancel_reason,
--     attempt_count, uncertain_since, first_attempted_at, last_attempted_at,
--     send_by, river_job_id, created_at)
--   mail_delivery_recovery(delivery_id, action)
--   river_job(id, state, attempt, max_attempts, kind, queue, args, metadata)
-- Only mail-recover inspect reports a sanitized last_error_code and eligibility.
CREATE OR REPLACE VIEW diagnostics.mail_backlog WITH (security_barrier = true) AS
SELECT
    d.delivery_id,
    d.source_kind,
    d.source_id,
    d.status,
    d.cancel_reason,
    d.attempt_count,
    (
        d.status IN ('dispatching', 'uncertain', 'needs_reconciliation')
        OR d.uncertain_since IS NOT NULL
    ) AS had_uncertain,
    coalesce(d.uncertain_since, d.last_attempted_at, d.first_attempted_at) AS effective_uncertain,
    d.uncertain_since,
    d.first_attempted_at,
    d.last_attempted_at,
    d.send_by,
    d.river_job_id,
    j.id AS matched_job_id,
    j.state::text AS job_state,
    j.attempt AS job_attempt,
    j.max_attempts,
    CASE WHEN j.metadata ->> 'op_ref' ~ '^[0-9a-f]{16}$' THEN j.metadata ->> 'op_ref' END AS op_ref
FROM app.mail_deliveries AS d
LEFT JOIN LATERAL (
    SELECT
        rj.id,
        rj.state,
        rj.attempt,
        rj.max_attempts,
        rj.metadata
    FROM app.river_job AS rj
    WHERE
        rj.kind = 'mail_send_v1'
        AND rj.queue = 'mail'
        AND (d.river_job_id IS NULL OR rj.id = d.river_job_id)
        AND rj.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
    ORDER BY rj.id DESC
    LIMIT 1
) AS j ON true
WHERE
    (
        d.status NOT IN ('accepted', 'cancelled')
        OR (
            d.status = 'cancelled'
            AND d.cancel_reason = 'expired'
            AND d.source_kind = ANY(
                string_to_array(
                    coalesce(current_setting('app.mandatory_mail_source_kinds', true), ''),
                    ','
                )
            )
        )
    )
    AND NOT EXISTS (
        SELECT 1
        FROM app.mail_delivery_recovery AS r
        WHERE
            r.delivery_id = d.delivery_id
            AND r.action IN ('dispose', 'reissue')
    )
ORDER BY d.created_at ASC;
