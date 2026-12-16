# Transactional Inbox

[Catalog](../README.md) · [Subscription contract](../jetstream/README.md) · [Inventory](../../../services/inventory/README.md)

**Promise.** A logical consumer applies the same event at most once to its local PostgreSQL state while its deduplication record is retained. The transport can deliver it many times.

1. Validate identity, event version and payload before invoking business work.
2. Begin a local transaction. Attempt to insert the unique pair `(logical_consumer, event_id)`. A preflight lookup alone cannot prevent concurrent duplicates.
3. On a new pair, perform the business change and any follow-up [Outbox](../outbox/README.md) enqueue in the same transaction. On a committed duplicate, skip the mutation.
4. Commit before acknowledging. On rollback or uncertain commit, leave the message eligible for redelivery. A lost ACK is safe to retry.
5. Retain the ledger through all supported replay, restore and delayed-delivery windows. Preserve the logical consumer identity across compatible deployments.

A new consumer name deliberately opens a new processing history. Treat that change as a data migration. For external effects, use provider idempotency and reconciliation. The local ledger alone cannot make a remote charge atomic.

Verify simultaneous duplicate deliveries, failure after ledger insertion, commit without ACK, delayed replay and a second independent consumer of the same event.
