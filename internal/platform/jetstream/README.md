# NATS JetStream

[Catalog](../README.md) · [Event contracts](../../../api/events/README.md) · [Dead-letter handling study](../../../docs/patterns/research/dead-letter-handling.md#what-the-broker-promises) · [Recovery](../../../docs/operations/README.md)

Use the native nats.go JetStream client. Provision streams, subject permissions, retention, capacity and durable consumer names explicitly. Configure verified connections, authentication, reconnect behavior and bounded shutdown. A deployment identity owns provisioning. Runtime identities publish or consume only approved subjects.

**Publish.** Use a stable event ID as the message ID, set a deadline and check that the intended stream confirmed storage. A timeout can hide a successful publish. A repeat beyond the broker deduplication window may create another stream sequence. Use [Limits retention and DiscardNew](../../../docs/technology.md#jobs-and-delivery), explicit age bounds and a tested replication and disk sync policy.

**Consume.** Use durable pull consumers with explicit ACKs. Bound outstanding work against database capacity. Align acknowledgement deadlines with handler duration or signal progress. Use delayed negative acknowledgements for retryable failures. Stop pulling before draining active handlers and closing clients.

**Exhaustion.** Capture [maximum-delivery advisories](https://docs.nats.io/learn/monitoring/advisories-and-events) durably. A sequence reference can expire with stream retention. Preserve a redrive copy or resolvable pointer before expiry and confirm quarantine before treating a permanent failure as handled. Write permanent failures and final-attempt payloads to durable quarantine before terminal acknowledgement. Cover worker death on the last attempt with a retained advisory stream and independent reconciliation before payload expiry.

Verify broker outage, reconnect, redelivery, backlog limits, exhausted delivery and restart with the same durable identity. Monitor publish failures, pending messages, oldest age, redelivery and acknowledgement delays.
