# Transactional Outbox

[Pattern catalog](../README.md) · [Publication design](../../../internal/platform/outbox/README.md) · [Delivery decision](../../decisions/005-delivery-profile.md) · [Messaging architecture](../../architecture/messaging/README.md)

Architectural study · 2026-12-16

**Commit the state change and its publication obligation in the producer’s transaction.** A relay delivers recorded events post-crash. Caller success proves only local commit (`L`); broker acceptance (`B`) and subscriber effects (`Cw`, `Cs`) carry separate evidence.

## Dual-write gaps and immutable snapshots

| First durable write | Failure | Surviving state |
| --- | --- | --- |
| Commit DB, then publish | Crash pre-send | Real order, no durable publication obligation; nothing to retry. |
| Publish to broker, then commit | Tx aborts | Phantom downstream work; rollback cannot recall the broker message. |

Sending inside an open tx still puts publish first; post-commit callbacks still put DB first ([Leach](https://brandur.org/job-drain)). Even crash-free, concurrent writers reach two stores in opposite orders ([Kleppmann 2016 ch. 2 pp. 45–53](https://martin.kleppmann.com/papers/stream-processing.pdf#page=55)).

Commit an **immutable snapshot `E`** (stable ID, order ID, revision, destination, needed facts) with the order inside the store’s atomic boundary — reading live rows later may see cancellation and lose quantities. **Every writer — including bulk importers — must write `E` or abort** (txs cannot detect omitted writes). Caller-reply uncertainty is separate ([Request idempotency](request-idempotency.md)).

## Relay crash (`B -> P`) and consumer handoff

Local commit (**`L`**), broker durable acceptance (**`B`**, stronger than socket write), and relay progress (**`P`**) are separate decisions; broker dispatch lets subscriber commits (`Cw`, `Cs`) precede `P`. If Warehouse commits `Cw` with a lost ACK, Sales is offline, and the relay crashes between `B` and `P`:

| Participant | Surviving evidence |
| --- | --- |
| Orders / store | `L` committed; pending intent proves neither `B`, `Cw`, nor `Cs`. |
| Replacement relay | Checkpoint excludes `E` — identical to a never-received send. |
| Broker | Accepted `E`; cannot infer `P`; missing Warehouse ACK fits pre-`Cw` crash or post-`Cw` loss. |
| Warehouse | Proves `Cw`; knows neither `Cs` nor `P`. |
| Sales | No local effect; silence cannot separate unpublished vs. delayed. |

Skipping `E` loses unpublished events; saving `P` pre-`B` reopens loss; empty lookup past retention proves nothing -> retry with original ID and bytes. Even with atomic destination publish + cursor, the **consumer commit-to-ACK window** still duplicates deliveries — handle consumer dedup and follow-ups via [Transactional Inbox](transactional-inbox.md) (and remote side effects via [Request idempotency](request-idempotency.md#when-the-payment-provider-has-already-acted)).

## Safety, liveness, and distributed commit

[Alpern & Schneider](https://www.cs.cornell.edu/fbs/publications/DefLiveness.pdf) split [Richardson’s outbox promise](https://microservices.io/patterns/data/transactional-outbox.html): **safety** couples state + `E` atomically, hides aborts, and retains publishable copies until `B` (a stopped relay satisfies safety forever); **progress** needs recovering relays reclaiming claims + fair retries, readable storage, eventually available broker/network, and recovering subscriptions (no delivery deadline).

**2PC / distributed commit:** Classic 2PC commits DB + enqueue jointly only after all participants prepare and can block holding resources on coordinator crash; replicated coordination survives coordinator crashes yet still needs every participant reachable to prepare ([Gray & Lamport §§2–4](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/02/tr-2003-96.pdf#page=8)). Broker outages block 2PC; outboxes keep committing within retention capacity at the cost of an unpublished window. Neither covers future consumer commits.

## Polling publisher vs. CDC log relay

Contrast with the repo’s [independent-delivery profile](../../decisions/005-delivery-profile.md) under **per-order consecutive revisions** (placement before cancel; unrelated orders concurrent), a **`6h` broker outage** with continuing writes, **`24h` recoverable source history**, and crashes pre-`P`:

| Dimension | [Polling publisher](https://microservices.io/patterns/data/polling-publisher.html) | [Transaction-log relay (CDC)](https://microservices.io/patterns/data/transaction-log-tailing.html) |
| --- | --- | --- |
| **Discovery** | Polls unfinished committed intents (read load + lag). | Decodes committed explicit-intent inserts from change log (skips aborts). |
| **Ordering** | Claims earliest unfinished revision/order; holds cancel until placement confirms. | Commit-ordered stream/source; confirm before next revision of same order. |
| **Progress** | Marks intents done post-ACK; reclaims claims (paused worker duplicates). | Single checkpoint over contiguous prefix (parallel sends stall cursor on gaps). |
| **Space** | Pending rows grow; catch-up reads/updates compete with OLTP. | Retains whole log segments incl. unrelated writes (quiet outbox fills disk). |
| **Failover** | Winning writes + unfinished intents (losing marks replays). | Winning writes + valid cursor + log segments (cursor alone cannot rebuild expired logs). |

* **Three ordering bugs:** (1) *Allocation order* ([Dudycz](https://event-driven.io/en/ordering_in_postgres_outbox/)): tx `#41` starts, `#42` commits first; high-water pollers skipping `<=42` drop `#41` (gaps also follow rollbacks; fixed delays fail on long txs -> revisit unfinished rows; waiting on all older txs stalls unrelated orders). (2) *Commit vs. publish* ([Morling](https://www.morling.dev/blog/revisiting-the-outbox-pattern/#_polling_vs_log_based_cdc)): log capture sees commit order without polling, yet breaks across streams or concurrent sends (placement timeout publishes cancel first). (3) *Effect order* (Richardson vs. [Helland CIDR 2007 §§3, 5](https://www.cidrdb.org/cidr2007/papers/cidr07p15.pdf)): per-entity publication vs. entity-migration reordering; transition consumers hold rev 2 for rev 1, latest-state replicas drop stale snapshots (ID alone misses gaps).
* **Failover & history:** Promoting a lagging replica without `L` post-`B` creates ghost orders — expose only commits surviving promised failures; reconcile source/broker/consumers and fence stale senders after inconsistent restores. Immediate intent delete ([Morling](https://www.morling.dev/blog/revisiting-the-outbox-pattern/#_housekeeping)) moves recovery onto WAL; if logs expire, only an intent archive preserves lost transitions ([Kleppmann ch. 2 pp. 61–62](https://martin.kleppmann.com/papers/stream-processing.pdf#page=71), [ch. 3 pp. 85–88](https://martin.kleppmann.com/papers/stream-processing.pdf#page=95)). [*DBLog* alg. 1](https://arxiv.org/pdf/2010.12597#page=4) brackets snapshot chunks with log markers and omits rows changed in between so newer state wins, without restoring deleted history.
* **Backlog drain ([Yanacek](https://aws.amazon.com/builders-library/avoiding-insurmountable-queue-backlogs/)):** `100/h × 6h = 600` pending; at `150/h` distinct confirmations (`50/h` net) catch-up takes **`12h`** (fits `24h` if load holds and old work runs); at `100/h` backlog **never drains**. Keep `E`’s ID on ambiguity; emit new events for corrections; log gaps on expired history rather than advancing cursors blindly.

| Stall signal | Owner / action | Recovery evidence |
| --- | --- | --- |
| Oldest intent ages / claim stalls | Relay ops reclaims/retries/paces; store/broker ops restore dep; throttle pre-disk-full. | Progress covers keys; history reclaimable. |
| Single intent fails repeatedly | Domain owner checks payload/dest, keeps evidence; confirm quarantine custody pre-cursor advance; hold dependent revisions. | Unchanged replay or authorized disposition (quarantine/abandon != published). |
| Publish succeeds, subscriber lags | Subscriber owner repairs gaps/replay limits and verifies local effects. | All required effects verified (empty outbox proves nothing). |

## Production accounts

| System & source | Observed mechanism / metric | Transferable boundary / limit |
| --- | --- | --- |
| **Kuper Tech** (Merkushin [Habr](https://habr.com/ru/companies/kuper/articles/819803/), [Jun 2024](https://dev.to/bibendi/transactional-outbox-from-idea-to-open-source-34ia)) | Storefront committed order + message; poller published (dual-dispatched in migration); consumer wrote unique inbox row while separate worker applied effect. | Inbox uniqueness enforces at-most-one admission, not atomic commit with `Cw` or relay checkpointing. |
| **Zalando** (Gallagher [2026](https://engineering.zalando.com/posts/2026/12/fabric-event-streams.html), [2025](https://engineering.zalando.com/posts/2025/12/contributing-to-debezium.html); Döpmann & Hülscher [2022](https://engineering.zalando.com/posts/2022/02/transactional-outbox-with-aws-lambda-and-dynamodb.html)) | CDC survived Jun 2023 **`3h 20m`** outage with zero loss; separate incident filled disk with retained WAL (quiet streams pin logs) forcing failover; **`26m`** routing 404 diverted valid events and advanced cursor ([Dead-letter handling](dead-letter-handling.md)). DynamoDB payments relay built events from before/after images (fallback replay reorders). | Cursor advance post-diversion != `P`; image-derived relays require full event facts in images. |
| **Sentry** (Story [outboxes](https://blog.sentry.io/designing-sentrys-cross-region-replication/#outboxes-4), [problems](https://blog.sentry.io/designing-sentrys-cross-region-replication/#problems-along-the-way-9)) | Committed change + replication task in same DB partition; worker called target directly and coalesced per object/category. | Fits latest-state replication; slow webhooks outlasted task-lock txs and had to move. |
| **Netflix Maestro** ([blog](https://netflixtechblog.com/100x-faster-how-we-supercharged-netflix-maestros-workflow-engine-028e9637f041)) | Committed state + job atomically; post-commit notify cut latency; scan requeued expired work; restart rebuilt queue; worker deleted on success. | Notify is latency-only (obligation durable); single worker != multi-subscriber fan-out. |
| **Zapier Events API** (Mahanti [2026](https://zapier.com/blog/lessons-from-using-outbox-pattern-at-scale/)) | Validated then wrote durable event record; poller published and deleted post-ACK; survived broker outages, but backlogs slowed restarts/maintenance. | Protects intake onward only; caller crashing between order commit and API send still has dual-write. |
| **Leach -> River** (Leach [2015](https://brandur.org/postgres-queues), [2017](https://brandur.org/job-drain#transactions-as-gates), [2023](https://brandur.org/river)) | Contention drove 2017 batched drain; 2023 reconsidered direct Postgres queues for fewer competing processes, better storage, one dependency. | Shares atomic enqueue with Richardson; differs on single-worker fulfillment vs. multi-subscriber broadcast. |
| **.NET vs. Morling** ([.NET v7.0](https://learn.microsoft.com/en-us/dotnet/architecture/microservices/), [ch. 6 figs. 6-22/23](https://learn.microsoft.com/en-us/dotnet/architecture/microservices/multi-container-microservice-net-applications/subscribe-events#designing-atomicity-and-resiliency-when-publishing-to-the-event-bus) vs. [Morling](https://www.morling.dev/blog/revisiting-the-outbox-pattern/#_polling_vs_log_based_cdc)) | .NET warns against inferring domain events from raw table diffs; Morling’s CDC reads an explicit producer-defined outbox row. | What to record and how to relay it are separate choices. |

## When to simplify and repository implementation

* **Single owner:** Finish in the original tx or enqueue one durable local job (Leach/River).
* **Current state only:** Periodic refresh or CDC + snapshot repair (*DBLog* alg. 1).
* **Different caller promise:** Best-effort hints when loss is harmless; wait for Warehouse or expose pending state when callers need `Cw` (a faster relay never turns `L` into `Cw`).

Use an outbox when publication must survive caller and producer crashes, delay is acceptable, and an owner recovers stalls. Cited reports establish no transferable outage window or duplicate rate for another workload. This template implements the River + JetStream outbox in [`internal/platform/outbox`](../../../internal/platform/outbox/README.md) with failure rehearsals in [Orders](../../../examples/messaging/orders/README.md), [Messaging qualification](../../architecture/messaging/qualification.md), and [`tests/README.md#minimum-failure-matrix`](../../../tests/README.md#minimum-failure-matrix).
