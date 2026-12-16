# Inventory

[Shop flow](../README.md) · [Inbox](../../internal/platform/inbox/README.md)

Inventory owns stock and reservation state. A read distinguishes zero units from a missing product. A stock lookup cannot reserve units. Use `cmd/inventory` for read RPC and `cmd/inventory-worker` for durable processing. Omit the server if no reader needs it.

Consume placement events in a local transaction. Use a database constraint and an [atomic conditional update](../../docs/patterns/research/optimistic-locking.md#when-a-simpler-design-suffices) or appropriate locking to prevent overselling. Commit the Inbox row, reservation decision and resulting Outbox event together. A rejection is a valid business outcome.

Release only the relevant active reservation. [A repeat cannot increase stock twice](../../docs/patterns/research/saga-choreography.md#repeated-release-and-early-cancellation). Test two orders competing for one unit, duplicate events, redelivery after commit, repeated release and a late release for a different reservation.
