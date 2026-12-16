# ADR 002 — Durable event delivery

**Status — superseded by [ADR 005](005-delivery-profile.md) on 16 December 2026.** The original provisional selection follows. Platform maintainers own the relay and ledger mechanisms. Each service owns event meaning, consumer identity, acceptable delay and recovery policy.

## Decision

For independent events choose native pgx transactions, [River transactional enqueue](https://riverqueue.com/docs/transactional-enqueueing), [JetStream publication](https://docs.nats.io/learn/jetstream/publishing) and a consumer-owned [Inbox](../../internal/platform/inbox/README.md). Use a dedicated job queue for publication. Store an immutable obligation beside the winning business change. Keep external calls outside the transaction.

The relay waits for publication confirmation. A successful send followed by an uncertain job completion can cause duplicates. The broker deduplication window is finite. A consumer transaction applies a local effect only for the first successful insertion of its event identity. Confirm the message after commit. External providers require their own idempotency and reconciliation.

Configure stalled-job rescue, backoff, capacity, retention and alerts. River's [bounded retries](https://riverqueue.com/docs/job-retries) can end in a discarded job. Retain unresolved obligations until explicit disposition. A job table is not a permanent event archive. Keep historical storage separate when needed.

## Alternatives

| Choice | Reason to reconsider |
| --- | --- |
| [Watermill Forwarder](https://watermill.io/advanced/forwarder/) | Useful when routing or broker portability warrants an extra abstraction. Its default SQL reader can wait behind earlier open transaction IDs. |
| Dedicated event table and relay | Useful for strict ordering, immutable history or specialized leasing. The team would own concurrency, retry, cleanup and recovery. |
| Change data capture | Consider with an operational replication pipeline, log retention controls and tested sink recovery. |
| Redis-backed jobs | Appropriate for work already owned by Redis. A PostgreSQL business write would still need a reliable handoff. |
| Direct send after commit | A process exit can lose the event between commit and send. Exclude this option for required publication. |

## Conditions

The baseline allows independent jobs to complete out of order. An aggregate that needs ordered transitions requires a revision and gap recovery or a distinct sequenced design. A provider charge, permanent audit history and cross-region durability are separate guarantees.

Before release, run the [failure matrix](../../tests/README.md) on independent service processes and roles. Verify shutdown, broker capacity rejection, retention, recovery after real process termination, job upgrades and consumer redrive. The [previous probes](evidence.md) establish feasibility only.
