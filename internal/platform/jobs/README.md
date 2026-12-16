# Background work

[Catalog](../README.md) · [Outbox](../outbox/README.md) · [Notifications](../../../services/notifications/README.md)

| Need | Mechanism | Failure owner |
| --- | --- | --- |
| Repeat a harmless read | Bounded periodic loop | Each replica may run it. A missed tick can wait for the next interval. |
| Schedule durable local work | River, with InsertTx when linked to a write | The service owns job kind, schema, deadline and safe retry. |
| React to another service's event | Durable JetStream consumer and Inbox | The subscription owns acknowledgement and replay. |

Use separate queue capacity for ordinary work and event publication. Define retry delay, jitter, timeout, concurrency, stalled-worker rescue, cancellation and retention for each job class. A periodic loop waits for completion before starting another run. Stop acquisition before shutdown. Report overdue or failed work.

An external call can succeed before a worker crashes. Reuse a provider key and reconcile ambiguous outcomes. Test scheduled execution after restart, exhausted attempts, worker interruption and safe replay. Every maintenance leader must recognize outstanding kinds across queues. Preserve job decoders through the entire supported restore and redrive horizon under [ADR 005](../../../docs/decisions/005-delivery-profile.md).
