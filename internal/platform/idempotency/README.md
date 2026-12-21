# Request idempotency

The service defines the operation, authenticated principal, tenant scope where applicable, semantic equality, lifetime and replayable outcomes. A generic HTTP response cache cannot make those decisions.

## Wire a protected write

The following recipe assumes that admission already covers the saved result. For [object-specific access](../../../tests/authorization.md#handoff-to-the-write-owner), `Lookup` and the conflict branch of `SaveTx` run `Match` before returning the saved response. If the permission rule needs an ID from that response, the owner must defer comparison until it has checked that ID. A mismatch itself reveals a prior decision. Never turn a missing or hidden target into a receipt miss.

1. Authenticate and authorize the operation before reading a protected body. Derive tenant and principal from trusted credentials and set a stable operation name. Call `idempotency.Key(r.Header)` for a single quoted, nonzero UUID. Reject key errors with 400. Validate the body and check access to the requested resource before disclosing a result.
2. Read [the receipt](schema.sql) on the primary with `Lookup(ctx, pool, scope, match)`. Use all four scope fields. Your `Match` compares the saved intent using its stored comparison version. Return an error for an unreadable version. An unequal intent yields `ErrMismatch` with an empty result. Return 422 without disclosing the prior input. For an equal intent check the response version and return the saved status and business fields. JSONB preserves semantic values. Use a byte column for a byte-for-byte contract.
3. Only on `pgx.ErrNoRows`, check capacity and obtain any external snapshot before starting a Read Committed transaction. Defer `postgres.Rollback(ctx, tx)`. Prepare the candidate receipt, including both versions, normalized intent, status and response. Call `saved, inserted, err := idempotency.SaveTx(ctx, tx, scope, candidate, match)`. Stop on any error. If `inserted` is false, return the winning decision without another write or commit. Otherwise apply the business change and enqueue required jobs on the same transaction. Only expose the new result after `postgres.Commit(ctx, tx)` succeeds.
4. On conflict, `SaveTx` reads the winner in a **new statement**. Treat `ErrUnresolved` and `postgres.ErrCommitUnknown` as unresolved outcomes. Reconcile under the same identity. A missing read during an in-flight commit cannot rule out a winner. Reserve 409 in-progress for positive evidence of concurrent execution of that intent. A lock timeout alone cannot establish that fact.

Call `CheckReplay` at startup and on readiness probes under the serving login. It checks every selected and filtered column in the lookup. A remote-only operation still requires its peer. The [receipt test](../../../tests/e2e/receipt_test.go) revokes a single column while Ping still succeeds and races independent requests through a lost commit reply.

When a decision depends on database-assigned values, elect the winner with the same unique scope on the business row first. An owner with a custom receipt table can keep its own SQL and readiness check. Keep one authoritative receipt per accepted operation.

Adapt the receipt schema and replace `__OWNER__` in the grant with the service name before committing the migration. Include service-specific references and publication evidence where required, restrict the allowed statuses and add owner checks to `verify.sql`. Runtime credentials can insert and read receipts. They cannot change or delete accepted decisions. Keep old readers through all retry and restore windows.

Test changed permissions, different principals, concurrent writes, conflicting input, lost commit replies and a successful replay with the downstream offline. Keep raw keys out of telemetry. After a loss of history stop retries and reconcile surviving records before resuming.
