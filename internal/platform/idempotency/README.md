# Request idempotency

The service defines the operation, authenticated principal, tenant scope where applicable, semantic equality, lifetime and replayable outcomes. A generic HTTP response cache cannot make those decisions.

## Wire a protected write

1. Authenticate and authorize the operation before reading a protected body. Derive tenant and principal from trusted credentials and set a stable operation name. Call `idempotency.Key(r.Header)` for a single quoted, nonzero UUID. Reject key errors with 400. Validate the body and check access to the requested resource before disclosing a result.
2. Read [the receipt](schema.sql) on the primary under all four key columns. Compare normalized intent using the saved comparison version. Return the saved status and versioned business fields on equality. On mismatch return 422 without exposing the prior input. JSONB preserves semantic values. Use a byte column instead for a byte-for-byte response contract.
3. On a miss, check capacity and obtain any external snapshot before starting the transaction. Prepare the historical result, then insert the receipt using `ON CONFLICT DO NOTHING RETURNING idempotency_key` under Read Committed. If the result needs database-assigned values, elect the winner with the same unique scope on the business row first. Only the winner writes the remaining state and enqueues any required jobs on the same transaction. Commit after every participant succeeds.
4. A loser reads the committed row in a **new statement** and compares as above. Treat a missing row or uncertain commit as unresolved. Retry under the original identity. Reserve 409 in-progress for positive evidence of concurrent execution of that intent. A lock timeout alone cannot establish that fact.

Adapt the scaffold before first application. Include service-specific references and publication evidence where required, restrict the allowed statuses and add owner checks to `verify.sql`. Runtime credentials can insert and read receipts. They cannot change or delete accepted decisions. Keep old readers through all retry and restore windows.

Test changed permissions, different principals, concurrent writes, conflicting input, lost commit replies and a successful replay with the downstream offline. Keep raw keys out of telemetry. After a loss of history stop retries and reconcile surviving records before resuming.
