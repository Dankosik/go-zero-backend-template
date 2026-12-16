# Event contracts

[Contract map](../README.md) · [Delivery semantics](../../docs/decisions/002-delivery.md)

A producer owns event meaning. A consumer owns its logical subscription and local effect. Use an immutable event ID, producer, type and version, entity ID, occurrence time and typed payload. Include a revision when order matters. Carry correlation and approved trace context separately. Keep raw HTTP keys and credentials out of messages.

The same event keeps its ID during transport retry or redrive. A new business decision gets a new ID. A consumer must detect inconsistent reuse and unsupported versions. The wire encoding remains open until the first producer and consumer are designed together.

| Proposed subject | Producer | Intended consumer and effect |
| --- | --- | --- |
| `orders.drafted.v1` | Orders | Audit fixture records the snapshot. No fulfillment starts. |
| `orders.created.v1` | Orders | Inventory attempts a reservation after explicit placement. |
| `inventory.reserved.v1` | Inventory | Payments creates a payment intent. |
| `inventory.rejected.v1` | Inventory | Orders records unavailable stock. |
| `payments.succeeded.v1` | Payments | Orders confirms the matching order. |
| `payments.failed.v1` | Payments | Orders starts compensation after a definitive failure. |
| `orders.release-requested.v1` | Orders | Inventory releases the matching reservation. This is a directed request. |
| `inventory.released.v1` | Inventory | Orders completes cancellation. |
| `orders.confirmed.v1` | Orders | Notifications schedules delivery. |

Prefer additive changes. Preserve decoding of outstanding event and job versions. Test duplicates, missing predecessors, malformed payloads, stale revisions and replay during a rolling upgrade. A timestamp or stream position alone cannot prove business causality.
