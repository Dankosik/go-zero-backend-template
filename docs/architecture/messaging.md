# Messaging and durable delivery

[Architecture](README.md) · [ADR 005](../decisions/005-delivery-profile.md) · [Operations](../operations/README.md) · [Independent restore](../operations/restore.md)

Use the smallest delivery mechanism that enforces the required business promise. Services never import one another's internals, read each other's tables, or inherit broker dependencies they do not use.

## Choose one local promise at a time

| Need | Mechanism | Required infrastructure |
| --- | --- | --- |
| Harmless periodic poll where missed ticks do not matter | In-process post-completion timer loop | Process only |
| Repeatable maintenance over current state | River periodic scan or an external scheduler | Existing store |
| Durable local background task or delayed deadline | Transactional job queue (River) in the owning service's database | PostgreSQL |
| Mandatory work for every elapsed period | Durable completion record per business key and period, with catch-up scans | PostgreSQL |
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
    subgraph Consumer["Subscriber boundary"]
        Sub --> CDB[(Subscriber PostgreSQL: inbox + effects + quarantine)]
    end
```

## Scheduling and downtime

* **Repeatable maintenance.** River keeps the schedule in the leader's memory. Share one schedule across all eligible leaders in a schema, including relays. Each needs permission to enqueue, while only the assigned worker polls the target queue. Leadership changes trigger a fresh scan. Outstanding scans coalesce and missed ticks can disappear. For example, expired browser sessions can be pruned in batches, leaving locked rows for the next pass. A service without River can invoke the same cleanup from an external scheduler under a bounded deadline.
* **One deadline.** Commit a delayed job with the business change. On execution check the current status, revision and deadline. Extending a draft schedules a successor in the same transaction so the old job can safely finish without expiring the draft.
* **Every period.** The product defines the calendar and the first period owed. On each scan find due periods without a completion record, including those missed during downtime. Commit each effect or durable follow-up with a unique record for that business key and period. Bound the batch and continue on subsequent scans.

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
* **Expand-first rollouts:** Apply additive database migrations first, deploy compatible subscribers and all eligible maintenance leaders next, enable writers of new formats only after readers can handle both old and new shapes, and retire old decoders only after backlog, rollback, quarantine, and backup-restore horizons close.

## Quarantine, lost final delivery, and transactional redrive

* **Retain complete originals:** Commit permanently invalid, unsupported, or conflicting deliveries to durable quarantine (keyed by logical consumer, stream generation, and sequence, preserving raw headers and bytes) **before** sending a terminal broker acknowledgement.
* **Advisories and broker counters are insufficient:** When a consumer exhausts finite delivery attempts and crashes before committing, a one-time broker max-delivery advisory can be lost, leaving pending counts at zero while the event was never applied. Operators inspect retained JetStream stream history (with standard NATS tooling) alongside read-only inbox and quarantine views to verify delivery gaps before taking recovery action.
* **Transactional redrive.** Never auto-replay malformed or conflicting records or republish them into shared streams. After fixing the cause, lock the open case and validate its original contents in one transaction. A matching inbox receipt lets the subscriber close the case without repeating the effect. Otherwise commit the normal effect, receipt, required follow-up and resolution together. A conflict leaves the case open for review.

## Capacity, retention, and lifecycle

* **Backlog catch-up requires spare throughput:** If new obligations arrive at rate `λ` and distinct useful completions run at rate `μ`, backlog drains only when `μ > λ`. Size database connection pools across all overlapping replicas, workers, surge capacity, and migrations; reject new obligations under saturation while keeping idempotent replay and recovery paths available.
* **Ordered shutdown and safe retirement:** On termination, withdraw readiness, stop admitting work and pulling deliveries through a single synchronization point, join in-flight work within budget (escalating to cooperative cancellation if exceeded), drain broker connections, flush telemetry, and close database pools last. Before retiring a worker or consumer permanently, fence writers first and verify zero unresolved jobs or open quarantine cases across active retention windows.

### When can evidence expire?

For each operation, work out the latest time each piece of evidence can be needed. Start at the original acceptance and **add delays along each possible path**, then take the latest deadline across alternatives. For example, a relay can wait in a queue through an outage, retry publication, then face broker backlog, quarantine investigation and a manual redrive. A backup containing the pending job can reintroduce it on the last permitted restore date. Include restore time and the remaining delivery path from that point. An unbounded redrive or restore policy gives no safe age for automatic deletion.

| Evidence | Before cleanup |
| --- | --- |
| Request receipt | Cover the last permitted client retry, including offline clients and in-flight requests. Preserve the saved result and intent comparison through recovery. Recheck current permissions on replay. |
| Jobs and outbox | Keep unresolved work, including cancelled or exhausted attempts awaiting a decision. River prunes completed jobs. If recovery needs original publication bytes or proof beyond that point, preserve them separately before pruning. |
| Broker history | Allow for the slowest required subscriber, missed final deliveries, investigation and capture for repair. Check both age and capacity limits. |
| Inbox and quarantine | Keep the consumer's event identity and content comparison through the last possible duplicate, including lost ACKs, redrives and restores. Keep original quarantine data until resolution and any required investigation finish. |
| Provider intent and outcome | Keep the original reference, request parameters needed for comparison and decision through reconciliation. The provider's duplicate protection may expire sooner. After an uncertain attempt, retry only within the guaranteed window with the same key and parameters. Otherwise reconcile. A restore cannot restart that window. |

**Sending another invitation email.** Only the local mail API extends the common Invitations contract with a resend operation. The original creator must still have read and invite permissions and access to the invitation. A new request reserves a sending slot and commits a separate delivery with its receipt. Replaying a request recovers the same acceptance without consuming a slot. The worker checks the original invitation before preparing the message and retains the delivery identity when recovering a failed attempt.

**Late requests.** Invitations uses the receipt as its only link from the caller's key to a creation or resend decision. Without it, an identical authorized retry can create another invitation or another mail job. Do not age out receipts unless a durable uniqueness rule still prevents duplicate effects or the product explicitly accepts that requests beyond a published window may execute as new. To reject expired keys, keep a scoped marker or enforce a verifiable expiry. When the window has elapsed or is unknown, clients should stop retrying and reconcile the original operation.

**Personal data.** Include receipt contents, quarantined bytes and backups in the product's access and erasure policy. If personal data must expire sooner, minimize what is stored and preserve only permitted evidence. Shorten the replay promise if the necessary evidence cannot be retained.

**Reader lifetime.** Keep decoders for saved intents, replies, jobs and events until the last supported recovery path closes. An empty live queue says nothing about older formats in quarantine or backups.

## Non-promises

This architecture does not guarantee cross-store exactly-once transactions, global message ordering, exact wall-clock delayed execution, infinite retention, automatic convergence of independently restored stores, or rollback across incompatible schema writes. Timeouts end waits only—they never prove whether a commit, publish, or external provider call succeeded.
