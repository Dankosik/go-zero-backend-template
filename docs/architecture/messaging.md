# Messaging and durable delivery

[Architecture](README.md) · [ADR 005](../decisions/005-delivery-profile.md) · [Operations](../operations/README.md) · [Independent restore](../operations/restore.md)

Use the smallest delivery mechanism that enforces the required business promise. Services never import one another's internals, read each other's tables, or inherit broker dependencies they do not use.

## Choose one local promise at a time

| Need | Mechanism | Required infrastructure |
| --- | --- | --- |
| Harmless periodic poll where missed ticks do not matter | In-process post-completion timer loop | Process only |
| Durable local background task or delayed deadline | Transactional job queue (River) in the owning service's database | PostgreSQL |
| Required cross-service event after a write | Transactional outbox job committed with state, published by a separate relay | API: PostgreSQL; relay: PostgreSQL + JetStream |
| Independent cross-service reaction | Durable pull subscription + transactional inbox ledger | JetStream + subscriber PostgreSQL |
| Mandatory downstream follow-up from a consumer | Enqueue next job or outbox obligation inside the inbox effect transaction | Add River (+ relay if publishing) in the subscriber |

```mermaid
flowchart LR
    Client --> API["Producer API"]
    subgraph Producer["Producer boundary"]
        API --> PDB[(Owner PostgreSQL: state + receipts + jobs)]
        PDB --> LocalWorker["Local job worker"]
        PDB --> Relay["Outbox relay"]
    end
    Relay -->|Immutable event + PubAck| Stream[(JetStream limits stream)]
    Stream --> Sub["Subscriber durable pull"]
    Stream --> Reconcile["Independent reconciliation"]
    subgraph Consumer["Subscriber boundary"]
        Sub --> CDB[(Subscriber PostgreSQL: inbox + effects + quarantine)]
        Reconcile --> CDB
    end
```

## Distinct identities

Keep operational identities separate so retries, redeliveries, and repairs never conflate distinct facts:

| Identity | Scope | Stability rule |
| --- | --- | --- |
| Idempotency key | One caller intent within an authorized operation | Reused across retries and uncertain commits; never reused for different intent. |
| Business entity ID | One domain record | Stable across edits and multiple emitted events. |
| Event ID | One accepted domain occurrence | Allocated once (UUIDv7) and preserved verbatim across retries, redeliveries, and redrives. |
| Job ID / attempt | Queue row vs. single execution | Job ID stays stable across retries; attempt changes on every claim. |
| Stream sequence & generation | Physical position in one broker stream generation | May change on republication, stream recreation, or restore; never used alone as business identity. |
| Logical consumer | One subscriber's business effect | Stable across compatible releases and recovery; renaming opens a new subscription history. |
| External provider key / ref | One remote side effect (payment, email) | Reused across safe retries and inquiries until reconciled. |
| Trace ID / causation ID | Diagnostic correlation vs. causal link | Trace ID may change across retries (linked via span links); causation ID points to the causing event ID. |

## Core delivery invariants

* **No network calls inside database transactions:** Perform authorization, idempotency lookup, and external reads before opening the write transaction. Commit business state, idempotency receipt, and durable job or outbox record atomically; publish to the broker and call external providers strictly outside SQL transactions.
* **Immutable publication bytes:** Encode binary event payloads once inside the winning write transaction (Protobuf serialization is not canonical) and bind destination, subject, immutable attributes, original raw occurrence timestamp, and payload digest to the stored obligation. Retries and redrives resend exact original bytes rather than re-reading mutable domain rows.
* **Process command separation:** Producer APIs never link broker clients or hold broker credentials; local workers run their own queues without broker access; migration DDL stays in a separate release command. Every eligible River maintenance leader in a database must recognize all retained job kinds and disable automatic deletion of unresolved cancelled or discarded jobs.
* **Transactional inbox before ACK:** Consumers insert the deduplication receipt keyed by `(logical consumer, event ID)` together with the local mutation and any mandatory follow-up job inside one database transaction, acknowledging the broker only after commit succeeds. Identical redeliveries re-acknowledge without repeating effects; conflicting content under the same event ID is quarantined without overwriting the committed winner.
* **External side effects:** Calling an external provider (payment gateway, email API) inside a database transaction risks charging or sending before a rollback. Split external effects into three explicit steps: commit intent + stable provider key + durable job; call the provider outside SQL and persist its reference; commit the verified terminal outcome and any follow-up event. After a lost provider reply, inquire by original reference and hold downstream state (such as reserved inventory) until verified.

## Ordering and mixed-release evolution

Independent event delivery provides **no global ordering** and **no automatic per-entity ordering** (concurrent writers, retries, and rescues can deliver a later revision before an earlier one):

* **Append-only consumers** record each verified occurrence once.
* **Latest-state views** ignore older revisions when intermediate transitions are dispensable.
* **Sequential state machines** enforce legal transitions and expected revisions inside the effect transaction, durably parking out-of-order successors separately from applied inbox receipts until missing predecessors are recovered.
* **Expand-first rollouts:** Apply additive database migrations first, deploy compatible subscribers, recovery commands, and all eligible maintenance leaders next, enable writers of new formats only after readers can handle both old and new shapes, and retire old decoders only after backlog, rollback, quarantine, and backup-restore horizons close.

## Quarantine, lost final delivery, and independent reconciliation

* **Retain complete originals:** Commit permanently invalid, unsupported, or conflicting deliveries to durable quarantine (keyed by logical consumer, stream generation, and sequence, preserving raw headers and bytes) **before** sending a terminal broker acknowledgement.
* **Advisories and broker counters are insufficient:** When a consumer exhausts finite delivery attempts and crashes before committing, a one-time broker max-delivery advisory can be lost, leaving pending counts at zero while the event was never applied. Likewise, a broker acknowledgement floor cannot bound recovery scans because one delayed message pins the floor while later messages exhaust behind it.
* **Independent reconciliation:** Run scheduled reconciliation outside the consumer restart loop, scanning retained stream history for each subscription up to a fixed upper sequence captured at pass start. Compare against inbox receipts, parked gaps, and quarantine; record unverified gaps explicitly whenever stream retention expires mid-scan or stream generation changes.
* **Controlled redrive:** Never auto-replay malformed or conflicting records and never republish publicly into shared streams (which wakes unrelated consumers or hits broker deduplication). Admit each operator-approved recovery attempt durably before execution, replay selectively through the affected subscriber's normal validation and inbox path, and verify closure against primary state on uncertain commits.

## Capacity, retention, and lifecycle

* **Backlog catch-up requires spare throughput:** If new obligations arrive at rate `λ` and distinct useful completions run at rate `μ`, backlog drains only when `μ > λ`. Size database connection pools across all overlapping replicas, workers, surge capacity, and migrations; reject new obligations under storage or WAL pressure while keeping idempotent replay and recovery paths available.
* **Retention is end-to-end additive:** Sequential delays add together—producer outage plus broker backlog plus quarantine investigation plus manual replay. Keep inbox receipts longer than every delayed, redriven, or restored duplicate, and keep broker stream retention longer than processing grace plus reconciliation interval, scan time, and capture margin.
* **Ordered shutdown and safe retirement:** On termination, withdraw readiness, stop admitting work and pulling deliveries through a single synchronization point, join in-flight work within budget (escalating to cooperative cancellation if exceeded), drain broker connections, flush telemetry, and close database pools last. Before retiring a worker or consumer permanently, fence writers first and verify zero unresolved jobs, unverified reconciliation gaps, or open quarantine cases across active retention windows.

## Non-promises

This architecture does not guarantee cross-store exactly-once transactions, global message ordering, exact wall-clock delayed execution, infinite retention, automatic convergence of independently restored stores, or rollback across incompatible schema writes. Timeouts end waits only—they never prove whether a commit, publish, or external provider call succeeded.
