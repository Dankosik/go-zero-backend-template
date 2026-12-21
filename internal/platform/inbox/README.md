# Transactional Inbox

[Catalog](../README.md) · [Transactional Inbox study](../../../docs/patterns/research/transactional-inbox.md) · [Subscription contract](../jetstream/README.md) · [Audit](../../../examples/messaging/audit/README.md)

**Promise.** A logical consumer applies the same event at most once to its local PostgreSQL state while its deduplication record is retained. The transport can deliver it many times.

## Local transaction

Copy [consume](consume/) for the subscriber. Its Go package is `inbox`. Add the [ledger and quarantine schema](consume/schema.sql) to the owner's migration history. Replace `__OWNER__` with the database owner name and add the product’s own effect tables, as in [Audit](../../../examples/messaging/audit/migrations/00001_audit.sql). Keep applied migrations immutable. Add [reconcile](reconcile/) and [redrive](redrive/) separately when adopting those recovery commands.

Call [NewSubscriber](consume/ready.go) with the worker pool under the startup deadline. It checks read and insert access to both tables and the two column updates used by the quarantine upsert. Check service-owned effects and follow-ups separately under the same startup deadline. If the check fails, restore access before consuming another delivery attempt.

Bind a pre-provisioned durable with `jetstream.Client.Bind`. Supply a stable logical name shared by every replica and a stream generation agreed with the recovery operator. See [Audit startup](../../../examples/messaging/audit/cmd/audit/main.go).

1. Pass `inbox.Handle(decode, effect)` to [subscriber.Run](consume/subscriber.go). The decoder validates the trusted subject, producer binding and payload. Return `ErrInvalid` or `ErrIncompatible` for permanently malformed data or unsupported contracts.
2. The handler calls [ApplyTx](consume/inbox.go) with the decoded identity. It attempts `INSERT … ON CONFLICT DO NOTHING` on the unique pair `(logical_consumer, event_id)`. On a new pair, perform the business mutation and any mandatory [Outbox](../outbox/README.md) enqueue on the supplied transaction. Verify expected row counts and return every failure.
3. If another transaction won, the next statement sees the committed receipt at Read Committed. Compare the subject, immutable attributes including the original `ce-time` spelling, and SHA-256 of the original bytes. A match skips the mutation. Delivery coordinates and trace context may change.
4. The subscriber calls [Process](consume/process.go) and selects the broker action from its result. Leave commit, rollback, quarantine and acknowledgements to the subscriber.

For an operation that can park a revision gap, pass an explicit transactional function to `subscriber.Run`. [Projection](../../../examples/messaging/projection/projection.go) persists the full pending delivery before returning success and calls `ApplyTx` only when the predecessor exists. Applying the ordinary handler to a missing predecessor would record a completed receipt too soon.

| Observed outcome | Broker action |
| --- | --- |
| Commit confirmed, including a verified duplicate | Bounded `DoubleAck`. A lost reply leaves the effect intact. |
| Known failure with attempts remaining | `NakWithDelay` uses the current delivery's BackOff interval, repeating the last entry or falling back to AckWait. Jitter shortens the delay by up to 10% while preserving the handler budget. |
| Invalid, incompatible or conflicting event, or failure on the final delivery | Roll back the failed application. [Capture](consume/quarantine.go) the original in a new transaction and send `Term` only after a confirmed commit. |
| Unknown application or capture commit | No acknowledgement. Check the original identity on redelivery or during [reconciliation](reconcile/README.md). |
| Handler panic | Roll back open work, return a classified error and leave the delivery recoverable. |

Preserve every exposed header spelling and value, including repeats, in the reversible header encoding. Malformed input can have a null event ID. The quarantine key uses logical consumer, stream, generation and stream sequence. A repeated capture checks the original evidence before updating observation time and count. A different body at the same coordinates requires investigation. Inspect and repair through the affected subscriber. A public republish could wake other consumers.

For read-only reconciliation, `Match` and `MatchQuarantine` also accept the worker pool. A read outside the transaction cannot authorize a write. Recheck the evidence inside the transaction that will capture the delivery.

The [recovery schema](../../../examples/messaging/audit/migrations/00002_redrive.sql) permits one unfinished attempt per quarantine case. A requested, uncertain or successfully redriven case must retain its attempt ID. Investigation and discard can retain the last ID. The operator still locks the case and verifies the recorded decision before changing its state. When adopting these rules in an existing database, inspect open attempts and append a migration to the owner's history.

## Shutdown and retention

Each loop owns one pull, bounded by one message, the durable byte limit and the shorter of one second and `MaxRequestExpires`. There is no prefetch queue. Cancellation stops new pulls. The final cancellation check admits a delivery on the same goroutine that owns the loop. The handler then has up to 1.5 seconds of the two-second delivery budget, leaving time for acknowledgement. The caller waits for `Run`, drains the broker through actual connection closure and then closes the database pool. A forced exit can strand a final attempt. Schedule reconciliation independently within the retained stream window.

Retain receipts through all supported replay, restore and delayed-delivery windows. Protect stored content and limit access to the owner and authorized operators. Retain unresolved copies even after the broker record expires.

A new consumer name deliberately opens a new processing history. Treat that change as a data migration. For external effects, use provider idempotency and reconciliation. The local ledger alone cannot make a remote charge atomic.

The [Audit fixture](../../../examples/messaging/audit/README.md) exercises simultaneous duplicates, rollback, physical evidence conflicts, lost replies and actual broker redelivery.
