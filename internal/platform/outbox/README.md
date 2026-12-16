# Transactional Outbox

[Catalog](../README.md) · [Architecture and failure analysis](../../../docs/patterns/research/transactional-outbox.md) · [Delivery decision](../../../docs/decisions/005-delivery-profile.md) · [Orders](../../../services/orders/README.md)

**Promise.** A winning business write and its publication obligation commit together. In the initial design a River job stores that obligation. The service supplies a stable event identity, versioned payload and subject. The relay owns delivery.

1. Validate and authorize the operation. Read any replay record before calling a remote dependency.
2. Write the new state in a PostgreSQL transaction. Only the transaction that creates the state enqueues the event through River InsertTx on that same handle.
3. Roll back both writes on an enqueue failure. Reconcile an uncertain commit using the original business key. A replay creates no second obligation.
4. A dedicated worker publishes immutable data using the original event ID. Complete only after a valid JetStream publication acknowledgement.
5. Retry uncertain publication with the same ID. A crash between publication and job completion can send the message twice. The [Inbox](../inbox/README.md) protects the consumer.

Use a separate publication queue with bounded capacity and monitored age. Apply [schema-wide rescue and retention](../../../docs/technology.md#jobs-and-delivery) on all eligible leaders. Preserve exhausted and cancelled jobs until an operator resolves them. Prevent accidental cancellation and alert before storage exhaustion. A worker backlog can survive broker downtime only within that capacity. Keep an audit archive separately when required.

Verify rollback, competing inserts, offline broker, restart after publication, retries beyond the broker window and redrive after exhaustion. No global or per-entity ordering follows from concurrent workers. Use a separate sequencing design when ordering is contractual.
