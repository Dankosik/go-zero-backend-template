INSERT INTO app.order_draft
    (tenant_id, draft_id, principal_id, idempotency_key, product_id, quantity,
     amount_minor, currency, offer_revision, revision, status, expires_at)
VALUES
    ('10000000-0000-4000-8000-000000000001', '019b9523-bb75-7370-be43-7d3fe8c3ae37',
     '20000000-0000-4000-8000-000000000001', '30000000-0000-4000-8000-000000000001',
     '019b9523-d560-7231-bfb1-c51e4fb513f5', 2, 100, 'USD', 7, 2, 'expired', '2026-12-20T13:00:45Z'),
    ('10000000-0000-4000-8000-000000000001', '20000000-0000-4000-8000-000000000002',
     '20000000-0000-4000-8000-000000000001', NULL,
     '019b9523-d560-7231-bfb1-c51e4fb513f5', 3, 150, 'USD', 8, 4, 'draft', now() - interval '1 minute');

WITH publication AS (
    INSERT INTO app.river_job (kind, queue, args, max_attempts)
    VALUES ('publish_event_v1', 'publish', $1::jsonb, 10)
    RETURNING id
), expiry AS (
    INSERT INTO app.river_job (kind, queue, args, max_attempts)
    VALUES ('order_draft_expiry_v1', 'default', $2::jsonb, 10)
)
INSERT INTO app.draft_request
    (tenant_id, principal_id, operation, idempotency_key, comparison_version,
     intent, response_version, http_status, response, draft_id, event_id,
     publication_job_id, publication_binding)
SELECT '10000000-0000-4000-8000-000000000001', '20000000-0000-4000-8000-000000000001',
       'create_draft', '30000000-0000-4000-8000-000000000001', 1,
       '{"productId":"019b9523-d560-7231-bfb1-c51e4fb513f5","quantity":2,"amountMinor":100,"currency":"USD","offerRevision":7}', 1, 201,
       '{"productId":"019b9523-d560-7231-bfb1-c51e4fb513f5","quantity":2,"amountMinor":100,"currency":"USD","offerRevision":7,
         "draftId":"019b9523-bb75-7370-be43-7d3fe8c3ae37","revision":1,"status":"draft","expiresAt":"2026-12-20T13:00:45Z"}',
       '019b9523-bb75-7370-be43-7d3fe8c3ae37', '019b9523-d718-7871-9e50-8abedb47bcb7',
       id, decode('5bcf346c2f5a5fe2d6eec696c5cc4f901c096fae0027543ce6f7de9b1fd8e34b', 'hex')
FROM publication;
