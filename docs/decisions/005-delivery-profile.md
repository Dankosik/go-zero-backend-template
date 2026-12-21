# ADR 005 — PostgreSQL publication and independent delivery

**Status — accepted direction, 16 December 2026.** Supersedes the provisional selection in [ADR 002](002-delivery.md). Platform maintainers own the integrations. Service owners set semantics, acceptable delay and recovery windows.

## Decision

The [Messaging acceptance boundaries](../architecture/messaging/ownership.md) assign the local transaction and recovery checks. A retained publication binds its destination and original bytes. A subscriber keeps raw event time and identifies quarantine evidence by subscription, stream generation and sequence. A final delivery can disappear without a usable advisory. [Independent reconciliation and controlled redrive](../architecture/messaging/recovery.md) belong to the subscriber. Verify detection and capture within the actual retained window before relying on recovery.

Use one pgx transaction for the winning write, replay record and River InsertTx. A versioned job retains the immutable publication obligation. Use a separate queue and publish through nats.go to a named JetStream stream. [Acknowledge receipt](../patterns/research/transactional-inbox.md#what-the-ack-means-in-three-designs) after the consuming service commits its Inbox entry, local effect and required follow-up. Preserve original bytes and ID across retries.

[Record](../../internal/platform/outbox/README.md#enqueue-and-deliver) returns the event ID, River job ID and immutable binding for the service to save on that transaction. Trace context stays outside the binding. The go-zero in-process queue and bulk executor cannot enlist work in the service's pgx transaction.

A queue isolates worker capacity. Every maintenance leader in a schema must handle every outstanding kind and apply the same retention settings. Disable automatic removal of unresolved discarded and cancelled jobs. Limit admission before storage exhaustion. Require explicit repair or disposition. The [delivery register](../technology.md#jobs-and-delivery) specifies rescue, retention, poisoning, sequencing and redrive.

Run local jobs and publication in separate commands. Each command registers the other queue's retained argument types for maintenance and fetches only its own queue. This lets PostgreSQL scheduling and rescue start during a broker outage. Rebuild and replace every eligible leader before enabling new writers. See [how Orders adds a job kind](../architecture/messaging/jobs.md#add-a-job-kind).

Keep the [startup check](../../internal/platform/jobs/README.md#leader-policy-and-rollout) for every retained River row. The [Orders worker grants](../../tests/adoption/testdata/messaging/services/orders/migrations/00002_river.sql) allow a [retry of even an aged completed row](../../tests/compatibility/messaging/river_test.go) before cleanup. A narrower publication repair command cannot enforce that boundary for other clients. Reconsider an exemption only when replay and restore cannot return unsupported work to an active leader.

For multiple events per decision, [outbox.Routes](../../internal/platform/outbox/routes.go) associates each job with an event ID and immutable binding in the owner's database. The service supplies the allowed routes and validates business invariants. Reject empty routes and missing grants at startup. Verify authorization before every send. [TestPublicationDecisions](../../tests/e2e/publication_test.go) covers a producer and a consuming worker.

A retry of an exhausted publication requires the original inspection result for the locked publication. Reinspect after a restart. For transient subscriber failures, derive the negative acknowledgement delay from the durable delivery schedule with bounded jitter. An uncertain commit remains eligible for broker timeout redelivery.

The [Inbox subscriber](../../internal/platform/inbox/README.md) checks grants, runs the transaction and chooses the acknowledgement from the commit result. The go-zero string consumer lacks the original JetStream delivery metadata and acknowledgement handle. Keep those with the subscriber. A parked revision requires a durable pending copy before acknowledgement. Check the recovery window against stream retention before registration. Zero requests immediate reconciliation.

Preserve River's distinction between an interrupted attempt, an explicit job cancellation and a failed attempt while removing worker error details. A worker that loses the commit response checks durable state under a separate bounded deadline. An interruption alone cannot establish that the transaction rolled back.

[Six conditions](../../tests/messaging-release.md#six-adr-005-gates) govern release. Retain unresolved obligations, qualify every maintenance leader, prove separate migrator/application/worker grants, verify replicated delivery and durable quarantine, meet River MPL distribution obligations and pass the full [failure matrix](../../tests/messaging-release.md#minimum-failure-matrix). Passing the design review closes the provisional choice only.

The Inbox subscriber pulls one message at a time. A positive server batch ceiling accommodates that request. Keep the [reference deployment](../../deploy/nats/README.md) at one and validate the byte limit separately because the subscriber uses it directly in every pull.

## Alternatives and consequences

An operator can close a recovered transition only with matching evidence for its required continuation. If cleanup removed the River job, keep the case unresolved until the owner can establish the outcome. A retained mismatch is a conflict. An unavailable database or a failed lock requires a separate diagnosis before another repair attempt.

The [Transactional Outbox study](../patterns/research/transactional-outbox.md) compares polling and log-based relays under the same outage and explains why a relay can resend an event the broker already accepted.

The [disposable checks](../technology.md#disposable-probes) observed recovery after a relay process died following publication and one local effect after omitted ACK. Watermill's SQL forwarding also recovered but waited behind an older open transaction. A dedicated relay adds leasing and cleanup. CDC adds replication and sink repair. Choose either when required sequencing, independent archival or an existing replication platform changes the trade-off.

The default makes no global order, indefinite delivery or remote exactly-once promise. Reopen before allowing an outage longer than retained history or a platform unable to preserve unresolved jobs. [Local checks](../../tests/messaging.md) exercise separate roles, process recovery and readers of retained work. The [deployment owner](../../tests/messaging-release.md) must still qualify actual overlapping versions, replicated delivery and restore. Promotion remains on hold.
