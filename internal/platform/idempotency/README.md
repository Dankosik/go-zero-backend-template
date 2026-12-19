# Request idempotency

[Catalog](../README.md) · [Architectural study](../../../docs/patterns/research/request-idempotency.md) · [Orders flow](../../../services/orders/README.md)

The service defines the operation, authenticated principal, tenant scope where applicable, semantic equality, lifetime and replayable outcomes. A generic HTTP response cache cannot make those decisions.

The [temporary data API](../../../api/foundation.md#disposable-data-api) demonstrates one operation-specific policy. Its [transaction](../../../tests/adoption/testdata/notes/services/notes/internal/repository/rename.go) saves the input with a primary key on space, actor and operation UUID. Only a winning conditional update may commit. The accepted revision is exactly the saved expected revision plus one. Under Read Committed a losing insert uses another statement to read the winner and rolls back its own empty attempt. Only successful edits occupy a key. The fixture never expires successful receipts or reuses identities. Choose the retention period and field privacy policy before adapting it.

If a lookup finds no receipt, the previous commit might still be running. Reenter through the same unique constraint. Stop retries and reconcile surviving records after a loss of history. Never use a cache to decide this.

Authorize every attempt before revealing a result. Validate exactly one key and the full input. Bind the key to the caller, operation and normalized business values. Look up a committed result before calling a volatile dependency. Return the original snapshot on an equal retry. Reject a conflicting request without changing the saved record.

On a miss, use a database constraint to elect a winner. Persist the business state, replay identity and required event together. A concurrent loser compares with the committed result. An uncertain commit requires reconciliation with the same key. Keep public errors stable and exclude raw keys from telemetry.

Test changed permissions, different buyers, concurrent writes, changed input, lost commit replies and a successful replay with Catalog offline. Idempotency tracks caller intent. [Inbox](../inbox/README.md) tracks event delivery.
