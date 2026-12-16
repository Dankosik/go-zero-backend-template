# Request idempotency

[Catalog](../README.md) · [Architectural study](../../../docs/patterns/research/request-idempotency.md) · [Orders flow](../../../services/orders/README.md)

The service defines the operation, authenticated principal, tenant scope where applicable, semantic equality, lifetime and replayable outcomes. A generic HTTP response cache cannot make those decisions.

Authorize every attempt before revealing a result. Validate exactly one key and the full input. Bind the key to the caller, operation and normalized business values. Look up a committed result before calling a volatile dependency. Return the original snapshot on an equal retry. Reject a conflicting request without changing the saved record.

On a miss, use a database constraint to elect a winner. Persist the business state, replay identity and required event together. A concurrent loser compares with the committed result. An uncertain commit requires reconciliation with the same key. Keep public errors stable and exclude raw keys from telemetry.

Test changed permissions, different buyers, concurrent writes, changed input, lost commit replies and a successful replay with Catalog offline. Idempotency tracks caller intent. [Inbox](../inbox/README.md) tracks event delivery.
