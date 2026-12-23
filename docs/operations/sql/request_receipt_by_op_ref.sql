-- Read-only lookup of a committed request receipt by safe 16-hex op_ref.
-- Usage in psql:
--   BEGIN TRANSACTION READ ONLY;
--   SET LOCAL app.op_ref = '0123456789abcdef';
--   \i docs/operations/sql/request_receipt_by_op_ref.sql
--   COMMIT;
--
-- Minimum privileges:
--   SELECT (tenant_id, principal_id, operation, idempotency_key,
--           comparison_version, response_version, http_status, accepted_at)
--   ON app.request_receipt.
-- Does not export intent, saved response body, or raw idempotency_key.
SELECT
    r.operation,
    r.comparison_version,
    r.response_version,
    r.http_status,
    r.accepted_at
FROM app.request_receipt AS r
WHERE
    left(
        encode(
            sha256(
                convert_to(
                    'v1|' || r.tenant_id::text || '|' || r.principal_id::text
                    || '|' || r.operation || '|' || r.idempotency_key::text,
                    'UTF8'
                )
            ),
            'hex'
        ),
        16
    ) = nullif(current_setting('app.op_ref', true), '')
ORDER BY r.accepted_at DESC;
