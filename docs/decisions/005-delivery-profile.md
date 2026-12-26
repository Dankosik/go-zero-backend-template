# ADR 005 — PostgreSQL publication and independent event delivery

Supersedes provisional ADR 002.

## Decision

Combine durable local jobs, transactional publication, and independent event consumption on a minimal self-hostable stack—PostgreSQL, River OSS, and NATS JetStream—without requiring every service to adopt all components:

* **Durable local work without a broker:** Commit business state and delayed or background jobs in one PostgreSQL transaction via River; stateless or single-service workloads need no broker.
* **Transactional outbox:** Commit the winning business change, idempotency receipt, and an immutable publication job (preserving event identity, target destination, immutable attributes, and encoded bytes) in one database transaction. A separate relay worker publishes outside SQL transactions and completes only on verified broker acknowledgement.
* **Independent delivery via JetStream:** Use file-backed limits-policy streams so one consumer's acknowledgement never removes another consumer's history. Each logical subscriber uses its own durable pull consumer with explicit acknowledgement.
* **Transactional inbox:** Commit the consumer deduplication receipt, local state mutation, and any mandatory follow-up job in one database transaction before acknowledging the broker. On duplicate redelivery, verify immutable content matches before re-acknowledging; quarantine conflicting content without overwriting the committed effect.
* **Strict process separation:** Producer APIs enqueue obligations without importing broker clients; relays publish without serving client HTTP; plain subscribers consume without needing job-queue dependencies unless they enqueue mandatory follow-ups.
* **Finite retries and explicit recovery:** Retain exhausted or cancelled jobs (disable silent auto-deletion on every maintenance leader) and ensure every eligible maintenance leader recognizes all retained job kinds before introducing new writers. Pair finite broker delivery limits with durable quarantine (committed before terminal acknowledgement), transactional inbox redrive, and operator inspection over retained stream history and diagnostic views instead of bespoke approval or reconciliation CLI frameworks.

## Alternatives and reversal triggers

* **Non-promises:** This profile does not promise global ordering, cross-store exactly-once transactions, infinite retention, or automatic convergence after independent store restores.
* **Alternatives:**
  * *Direct broker publish* loses events or emits phantom work across crashes; suitable only for expendable notices.
  * *Dedicated PostgreSQL outbox table* buys independent archival, sequencing, and narrower grants at the cost of building and operating custom leasing, fairness, cleanup, and repair.
  * *CDC (e.g. Debezium) + Kafka* fits existing streaming platforms, strict partitioned ordering, or log-scale replay, adding replication-slot WAL management and partition operations.
  * *RabbitMQ or Temporal* fit AMQP ecosystems or long-running centrally orchestrated workflows with complex timers.
* **Reopen when:** Outages routinely outlive bounded retention, strict per-entity publication ordering becomes mandatory without consumer-side gap repair, or schema-wide River maintenance policy becomes incompatible with workload isolation.

[Messaging architecture](../architecture/messaging.md) · [Independent restore](../operations/restore.md)
