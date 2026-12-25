# Transactional Inbox

[Pattern catalog](../README.md) · [Inbox contract](../../../internal/platform/inbox/README.md) · [Delivery decision](../../decisions/005-delivery-profile.md) · [Recovery](../../architecture/messaging/recovery.md)

Architectural study · 2026-12-16

**Process repeated deliveries into one local effect by making every attempt compete for the same durable receipt.** One transaction records event identity, mutates state, and persists any follow-up obligation.

## Missing ACKs and competing workers

When a broker delivers `E` (from a [Transactional Outbox](transactional-outbox.md)) and hears no ACK, either (1) the worker died pre-commit (suppressing loses the update) or (2) it committed and died pre-ACK (reapplying duplicates it). ACKing pre-commit risks loss; committing first preserves recovery while leaving duplicates open. **Broker decides redelivery; subscriber decides reapplication from durable state** ([Request idempotency](request-idempotency.md)). Each [Publish-Subscribe](https://www.enterpriseintegrationpatterns.com/patterns/messaging/PublishSubscribeChannel.html) subscription tracks receipts independently; [Competing Consumers](https://www.enterpriseintegrationpatterns.com/patterns/messaging/CompetingConsumers.html) share one store (Hohpe & Woolf, [*EIP* 2003 chs. 4, 10](https://www.informit.com/store/enterprise-integration-patterns-designing-building-9780321200686)).

* **Follow-up coupling (`F`):** Repeating handlers emits duplicate follow-ups ([Dahan 2012](https://udidahan.com/2012/12/31/life-without-distributed-transactions/)), whereas committing only the receipt and dying pre-publish drops `F`. Commit receipt, state, and outbox obligation `F` together.
* **Concurrency modes:** Store allows one receipt insert per `(logical_consumer, event_id)`; pre-lookup races. [Particular SQL modes](https://docs.particular.net/persistence/sql/outbox) contrast **claim-first** (blocks rivals pre-handler) vs. **commit-time rollback** (runs both, rolls loser back) — guarantee covers **committed effects**, not handler invocations. Expired leases never stop paused workers ([Kleppmann](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html)). Receipts block duplicate `E`, not distinct superseding events like cancellations.

| Failure / overlap | Survives | Next attempt |
| --- | --- | --- |
| Replicas overlap | In-flight claim proves nothing | Wait/retry without ACK; on commit compare `E`, on abort re-compete. |
| Crash pre-commit (abort) | No receipt, state, or `F` | Claim and apply `E` (pre-committed receipt hides lost work). |
| Crash post-commit, pre-ACK | Receipt, state, one `F` | Match receipt, skip all 3 writes, ACK (deferred receipt double-applies). |
| Commit reply lost | All 3 facts or none | Leave `E` retryable; resolve on primary (timeout/stale read != rollback). |

## What the ACK means in three designs

The repository’s [delivery profile](../../decisions/005-delivery-profile.md) and [`internal/platform/inbox`](../../../internal/platform/inbox/README.md) use Design 1 (`DoubleAck` post-commit).

| ACK point | Durable evidence | Crash recovery |
| --- | --- | --- |
| **Post-commit** ([Richardson](https://microservices.io/patterns/communication-style/idempotent-consumer.html) + outbox; ADR 005) | Receipt, effect, pending `F` | Broker retries unACKed `E`; relay recovers `F` after `E` retires. |
| **Post-stage** ([Dudycz](https://event-driven.io/en/outbox_inbox_patterns_and_delivery_guarantees_explained/)) | Unique pending event | Subscriber owns durable local queue (claim, retry, quarantine, commit effect + `F`). Shortens broker hold; empty broker hides local backlog. |
| **Post-dispatch** ([Particular](https://docs.particular.net/nservicebus/outbox/)) | Commit + dispatch record | Redelivery resumes dispatch without re-mutating; send-to-mark crash repeats `F`; output outage stalls input. |

Monitor oldest unfinished age where work is owed. Under [Alpern & Schneider](https://www.cs.cornell.edu/fbs/publications/DefLiveness.pdf), **safety** needs stable IDs, single authority across failover, atomic writes, retained receipts, and universal writer compliance (stopped subscriber stays *at most one*); **progress** needs recoverable inputs, healthy turns, claim cleanup, eventual commits, and bounded poison-pill retries with explicit disposition (execution adds *at least one*; ACK and `F` need further progress).

## Identity, restore divergence, and external effects

* **Scope & conflicts:** Key by `(logical_consumer, occurrence_id)` (replica names let siblings both win; global flags suppress peers; renaming starts fresh history; namespace `E` per producer/tenant; order IDs span placement + cancel while delivery tokens rotate). Bind receipt to subject, immutable attributes, and payload digest (excluding delivery metadata); changed payload under same `E` keeps original decision and durably quarantines conflict pre-retire (races pick first valid copy, not truth; Featonby in [Request idempotency](request-idempotency.md)). Distinct IDs for one purchase admit both unless blocked upstream.
* **Retention:** Retain past outages + backlog + retries + quarantine + operator replay + restore (`7d` parked + `2d` queued = `9d`). Route expired deliveries to reconciliation (late duplicate or first arrival). Helland/RIFL migration/leases in [Request idempotency](request-idempotency.md) (timers fail on archive replays).
* **Restore divergence** ([Kleppmann 2016 ch. 3 pp. 85–86](https://martin.kleppmann.com/papers/stream-processing.pdf#page=95); [Recovery](../../architecture/messaging/recovery.md#restore-independently-backed-up-stores)) — one subscriber restores an older snapshot while peers/carriers keep later state:

| Recovered state | Consequence |
| --- | --- |
| Store predates `E`; broker includes `E` | Delivery stopped; missing locally (delete-on-ACK queue needs archive). |
| Broker rewinds past store | Safe only while receipts survive; replay may re-emit honored remote calls. |
| State survives; receipt missing | Replay reapplies mutation. |
| Receipt survives; state missing | Dedup suppresses required repair. |

**Restore rule:** Stop old writers/dispatch; restore state, receipts, and intents to one aligned point; compare progress; replay missing history in isolation **preserving `F`’s original ID** (fresh `F` bypasses downstream dedup); reconcile published requests/carriers pre-release; escalate unrecoverable gaps.

**External side effects:** Calling carriers pre-commit risks orphan labels; post-commit without durable obligation loses labels on crash. Save obligation + stable ref pre-call and reconcile lost replies ([Request idempotency](request-idempotency.md#when-the-payment-provider-has-already-acted)). Per Davidovič ([*SRE* ch. 24](https://sre.google/sre-book/distributed-periodic-scheduling/#resolving-partial-failures)), schedulers may accept missed launches when duplicates cost more to fix; retrying `E` is safer because the subscriber owns both effect and receipt.

## Production evidence

For competing-worker duplicate awards after partial failure and `5m` lock expiry, see GrabUnlimited (2024) in [Saga choreography](saga-choreography.md).

| System & source | Observed mechanism / metric | Transferable boundary / limit |
| --- | --- | --- |
| **Segment** (Abu Shareb [2017](https://www.twilio.com/en-us/blog/insights/exactly-once-delivery#theproblem), [topology](https://www.twilio.com/en-us/blog/insights/exactly-once-delivery#kafka-topology), [repair](https://www.twilio.com/en-us/blog/insights/exactly-once-delivery#reading-the-output-topic), [prod](https://www.twilio.com/en-us/blog/insights/exactly-once-delivery#inproduction), [eviction](https://www.twilio.com/en-us/blog/insights/exactly-once-delivery#deletion-sizebound-not-timebound)) | **`0.6%`** API duplicates over `4w`. Kafka partitioned by ID + local index + output topic (3 writes); recovery scanned output topic for gaps. `4w` history shrank **`<1d`** under size eviction. | API rate != broker redelivery; output log proves publish only (not DB writes); capacity caps retention. |
| **GCP Pub/Sub + Dataflow & MillWheel** (Khan [blog](https://cloud.google.com/blog/products/data-analytics/handling-duplicate-data-in-streaming-pipeline-using-pubsub-dataflow), Dataflow [EOS](https://docs.cloud.google.com/dataflow/docs/concepts/streaming-with-cloud-pubsub#exactly-once-processing), [shuffle](https://docs.cloud.google.com/dataflow/docs/concepts/exactly-once#streaming-shuffle); Akidau [PVLDB 2013 §§6.1–6.2](https://research.google.com/pubs/archive/41378.pdf#page=6), [§8.4](https://research.google.com/pubs/archive/41378.pdf#page=10)) | Dataflow ACKs post-first-stage persist, dedups by broker ID (fresh publish passes), keeps shuffle catalogs/checkpoints. MillWheel (billing) commits input ID, state, and pending outputs atomically pre-ACK, fencing stale writers. | MillWheel reclaims IDs once internal senders stop (external replays lack that proof); omits Dataflow’s connector tx. |
| **Uber ad events** (Tsafatinos [2021](https://www.uber.com/us/en/blog/real-time-exactly-once-ad-event-processing/)) | Keyed dedup + checkpoints aligning Kafka offsets with aggregates; readers skip uncommitted output; budget uses aggregate ID as key, analytics upserts, warehouse dedups. | Stream coordinates visibility; sinks enforce repeats; stalls delay budgets; omits min latency, budget tx, rebuild ID preservation. |

## Smaller designs, ordering, and EOS

Hohpe & Woolf ([Idempotent Receiver](https://www.enterpriseintegrationpatterns.com/patterns/messaging/IdempotentReceiver.html)) and Richardson ([examples](https://microservices.io/post/microservices/patterns/2020/10/16/idempotent-consumer.html)) test shortcuts over the full effect including `F`:

| Mechanism | Sufficient when | Counterexample |
| --- | --- | --- |
| **Broker dedup** | Duplicate enqueue in window ([SQS FIFO `5m`](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/FIFO-queues-exactly-once-processing.html)). | One message redelivered post-crash ([visibility timeout](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-visibility-timeout.html)). |
| **Naturally idempotent** | Set-membership insert. | Counter increment or fresh `F`/attempt. |
| **Business row** | Permanent row commits with `F`. | Post-pack delete erases proof; late copy reopens. |
| **Ordered checkpoint** | Output + contiguous prefix ([LinkedIn Kafka 2011 §§3.3–4](https://www.microsoft.com/en-us/research/wp-content/uploads/2017/09/Kafka.pdf#page=4)). | Offset misses republished `E`; skipping gap drops work. |

* **Ordering hazard:** Replaying `balance = 80` after `balance = 60` reverts state; revision checks supersede older full snapshots, yet seeing rev `12` cannot drop unseen increment `11`. [Monzo’s Kafka queue (2024)](https://monzo.com/blog/how-we-built-a-queue-on-top-of-kafka) runs work concurrently while holding committed offsets behind unfinished items, bounding run-ahead and isolating per-group retries.
* **EOS boundary:** [Narkhede & Wang](https://www.confluent.io/blog/exactly-once-semantics-are-possible-heres-how-apache-kafka-does-it/) commit offsets+state+output inside stream processing; [Tyler Treat](https://bravenewgeek.com/you-cannot-have-exactly-once-delivery-redux/) rejects calling that single delivery; Kleppmann, Beresford & Svingen ([*OLEP* 2019](https://martin.kleppmann.com/papers/olep-cacm.pdf#page=4)) note stream rewind cannot roll back independent DBs.

**Decision & verification:** Use an inbox when repeats change outcomes, deliveries overlap/recur independently, and no permanent row or checkpoint proves completion (cost: per-ID row, contention, history recovery). External reports omit an exact lost-ACK-to-competing-replica trace; this repo verifies the path in [`internal/platform/inbox`](../../../internal/platform/inbox/README.md), [Audit](../../../examples/messaging/audit/README.md), [`saga_test.go`](../../../examples/inventory/integration/saga_test.go), and [`tests/README.md#minimum-failure-matrix`](../../../tests/README.md#minimum-failure-matrix).
