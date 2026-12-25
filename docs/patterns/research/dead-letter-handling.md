# Dead-letter handling

[Pattern catalog](../README.md) · [Delivery profile](../../decisions/005-delivery-profile.md) · [Incident decisions](../../operations/README.md#incident-decisions)

Architectural study · 2026-12-16

**The subscription owner stays accountable for unfinished work until it proves the outcome or an authorized disposition.** Diverting failures unblocks healthy traffic, yet creates a second delivery problem: recovering work pre-expiry without repeating effects or breaking order.

## Foundations and ownership model

[Bernstein, Hsu & Mann (SIGMOD 1990, §4.2 & Fig. 3)](https://sigmodrecord.org/publications/sigmodRecord/9006/pdfs/93605.98721.pdf#page=6) roll back work + dequeue on crash, diverting poison messages to an error queue after bounded consecutive aborts while leaving resolution open. Hohpe & Woolf (*Enterprise Integration Patterns*, [2003, ch. 4](https://www.informit.com/store/enterprise-integration-patterns-designing-building-9780321200686)) separate broker-local [Dead Letter Channels](https://www.enterpriseintegrationpatterns.com/patterns/messaging/DeadLetterChannel.html) (no transfer network fault) from receiver-owned [Invalid Message Channels](https://www.enterpriseintegrationpatterns.com/patterns/messaging/InvalidMessageChannel.html) (receiver knows schema) under [Guaranteed Delivery](https://www.enterpriseintegrationpatterns.com/patterns/messaging/GuaranteedMessaging.html) (keep copy until next store durably accepts). For E2E delivery vs business outcomes, durable receipts, and late retries, see [`request-idempotency.md`](request-idempotency.md) (Saltzer/Reed/Clark, Helland, RIFL, Featonby); dead-letter delta: a quarantine receipt proves custody transfer, never non-execution, and human redrive arrives far outside caller retry windows.

**Hypothetical model:** `Warehouse → Broker → Reporting (ack post-commit) & Inventory (normal: commit effect+ID to Stock ledger → ack; invalid/exhausted: durable case+evidence to Quarantine → release delivery → Recovery owner claims: redrive 1 attempt via Inventory/Ledger OR authorized disposition)`. Platform ops lack authority to discard movements.

| Inventory failure | Decision & custody |
| --- | --- |
| Deadlock / rollback | Keep open; bounded delayed retry commits and acks without a case. |
| Truncated body (known format) | Save raw bytes + safe reason pre-release; if ID unreadable, key by subscription + immutable source coordinates; ask warehouse to reconstruct. |
| Offline dependency at final attempt | Transfer unresolved case + history; exhaustion proves neither bad input nor zero effect. |
| Worker crash on final attempt pre-record | Error handler never runs; independent observer locates broker/authoritative copy and reconciles pre-expiry even without alerts. |

**Missing receipt & invariant:** Sending movement 41 to quarantine without a reply hides two histories: (1) write failed—releasing source loses the last copy (retain, retry, slow intake); (2) write committed, reply lost (or crash post-confirm pre-ACK)—lookup/repeat under same case ID so redelivery finds the open case or result. On source expiry, use self-contained quarantine copies (sequence pointers break); if both are gone, reconcile warehouse vs ledger and log irrecoverable gaps (expiry never authorizes skipping). **Invariant:** until resolution, preserve `>= 1` durable discoverable recovery path + 1 accountable owner; commit case + source advance together in one store, or confirm destination first and tolerate overlap across stores (same on redrive—submission ≠ execution).

## Broker contracts

| Broker | Published behavior | Consequence |
| --- | --- | --- |
| **NATS JetStream** | [At-least-once](https://docs.nats.io/concepts/jetstream); [one-time max-delivery advisory](https://docs.nats.io/learn/monitoring/advisories-and-events) (stream, consumer, seq, count); body follows [stream retention](https://docs.nats.io/learn/jetstream/your-first-stream). Repro ([NATS #7817](https://github.com/nats-io/nats-server/issues/7817), v2.12.3/4 replicated work-queue): 20 advisories, `9/20` bodies kept ([fix](https://github.com/nats-io/nats-server/commit/a07f134d51a727fa051a042233ce00a8c18374f9)). | Advisories outlive bodies; test post-exhaustion fetch and capture while live. |
| **GCP Pub/Sub** | [Dead-letter forwarding](https://docs.cloud.google.com/pubsub/docs/dead-letter-topics) is best effort; delivery cap approximate. | Transport signal only; track recovery separately. |
| **RabbitMQ** | Default [DLX](https://www.rabbitmq.com/docs/dlx) can drop source unconfirmed (message expiry routes; queue expiry doesn't). [Quorum queues](https://www.rabbitmq.com/docs/quorum-queues) hold source until confirm. | Retries duplicate transfers; unconfirmed quorum transfers fill source and block publishers. |
| **Amazon SQS** | [Standard DLQ](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-dead-letter-queues.html) expiry runs from original enqueue (age counts DLQ time); FIFO resets on entry. [Redrive](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-configure-dead-letter-queue-redrive.html) assigns new IDs and interleaves live messages. | Keep original time, logical ID, revision; new transport IDs cannot block repeats. |
| **Azure Service Bus** | [DLQ](https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-dead-letter-queues) ignores TTL; no auto-cleanup. | Own access, capacity, and deletion explicitly. |

## Ordering and practitioner trade-offs

[Villeda (patterns 3–4)](https://www.confluent.io/blog/error-handling-patterns-in-kafka/): start `6` units, replenish `< 3`; mvt 41 `+4`, mvt 42 `-4`. `41 → 42` gives `6 → 10 → 6` (no purchase); `41 quarantined → 42 applied → 41 replayed` gives `6 → 2 → 6` (**purchase already sent**). Both ran once, yet intermediate state triggered an irreversible rule ([Lamport, 1978, partial order](https://lamport.azurewebsites.net/pubs/time-clocks.pdf#page=2)):

| Approach | Owner & state | Effect on successors |
| --- | --- | --- |
| Broker routing | Broker acts on reject/expiry/exhaustion (survives crash). | Independent work passes; broker cannot infer dependencies on 41. |
| App quarantine | Inventory logs gap durably pre-advance; workers verify expected item rev at commit. | Holds 42 behind 41 while other items run; rebuild waiting set on restart pre-intake. |
| Pause partition | Checkpoint holds last contiguous success; blocks in-flight commits past gap. | Stalls unrelated partition items (other partitions run); retention keeps ticking. |

On unreadable keys, pause the smallest enclosing boundary across reassignment; on unfillable gaps, reconcile from authority before releasing dependents. Version checks ≠ dedup: a projection at cancel rev `3` drops unseen create rev `1`, whereas a ledger owing every movement cannot.

**Dahan vs Bell:** [Dahan (2007](https://udidahan.com/2007/02/15/its-poison-i-tell-you-poison/), [2008)](https://learn.microsoft.com/en-us/archive/msdn-magazine/2008/july/building-scalable-systems-that-handle-failure-without-losing-data) retries deadlocks, diverts deserialization errors immediately, and drops expiring feeds; [Bell (2021)](https://developer.confluent.io/learn-more/podcasts/handling-message-errors-and-dead-letter-queues-in-apache-kafka-ft-jason-bell/) notes schema registries fail and questions storing disposable data. Resolution: divert only payloads failing reproducibly under healthy readers (slow intake on shared faults); per-item ordering needs durable waiting state; disposable feeds can expire, stock movements leave discrepancies.

## Safe redrive and disposition

Additive updates need duplicate memory ([Hohpe & Woolf, Idempotent Receiver](https://www.enterpriseintegrationpatterns.com/patterns/messaging/IdempotentReceiver.html); durable receipts in [`request-idempotency.md`](request-idempotency.md)).

* **Three deadlines:** **Capture** (`12:00` expiry − `11:58` retry end → `<= 2 min` to discover/fetch/save; eviction shrinks it; pointers depend on source); **Resolution** (self-contained copies last only while evidence/keys survive; escalate pre-expiry); **Duplicate protection** (5-day case outlives 1-day receipts; retain memory across max replay/restore, else block auto-run and reconcile).
* **Six recovery steps:** (1) **Claim** with subscription, source pos, tenant, event ID/ver, orig time, failure class, attempts, deadlines, single active owner; (2) **Protect** raw bytes/attributes encrypted with separated audited inspect/replay/discard roles, propagated deletes, opaque alert refs ([OWASP Logging](https://cheatsheetseries.owasp.org/cheatsheets/Logging_Cheat_Sheet.html#data-to-exclude); [SQS SSE](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-server-side-encryption.html): unencrypted source message can stay unencrypted in encrypted DLQ); (3) **Resolve uncertainty** under same subscriber+event ID checking immutable bytes and serializing commits (investigate conflicting bytes; quantity edits need linked correction); (4) **Check external effects**—outbox ≠ supplier execution, query ref and retry only inside dedup guarantee or proven non-execution ([`request-idempotency.md`](request-idempotency.md)); (5) **Test repair small**—recheck auth/predecessors, target affected subscriber via normal checks (keep app ID past transport dedup), cap to spare capacity, count redrives across transport IDs, halt on recurrence/budget (archive ≠ closure); (6) **Verify & close** with outcome, who/why/when, dependent reconciliation, and unblocked successors.

## Production evidence

| System & source | Observed mechanism / metric | Transferable boundary / limit |
| --- | --- | --- |
| **Uber Insurance** ([Ning Xia](https://www.uber.com/us/en/blog/reliable-reprocessing/)) | Per-flow retry/DLQ topics; publish failure pre-advance; redrive via first retry topic. | Needs reordering tolerance & idempotent downstreams; no atomic business+transfer commit. |
| **Monzo Kafka** ([Monzo](https://monzo.com/blog/how-we-built-a-queue-on-top-of-kafka)) | Rejected parent-topic replay (redelivers to succeeded groups); replays target affected group and re-DLQ failures. | Selective per-group recovery prevents cross-subscriber fan-out; no atomic business+transfer commit. |
| **Zalando** ([Gallagher, pub. 2 Dec 2026](https://engineering.zalando.com/posts/2026/12/fabric-event-streams.html)) | Misrouted gateway returned `404` for `26 min`; connector treated `4xx` as poison, unpacked batches to single calls, DLQ'd valid events, advanced slots → throughput collapsed, DB lag grew; replayed & reclassified unexpected `404` transient. | Poison-record path amplifies shared outages. No incident date, replay count, or recovery order. |
| **incident.io** ([18 Nov 2022](https://incident.io/blog/intermittent-downtime)) | Unhandled welcome-message crash killed shared web process; engineers purged subscriptions and disabled nonessential sources, accepting best-effort loss. | Shared worker/web process spreads crashes; pre-settlement crashes need independent recovery. No DLQ policy/count. |
| **Sainsbury's** ([Pemberton, pub. Jul 2019](https://medium.com/sainsburys-engineering/the-postmortem-a-life-breathing-exercise-6b359db25893)) | Single-AZ outbound fault filled DLQ while alert failed; spotted manually, fixed node, replayed; some emails missed (groceries arrived). | Needs independent discovery beyond DLQ alerts. No per-email reconciliation or broker-loss proof. |
| **PagerDuty** ([19 Oct 2025](https://status.pagerduty.com/incident_details/__POST_PG4J9N2)) | DB upgrade stalled scheduling `13:57–14:00 UTC`; events DLQ'd & replayed; `1` scheduling + `2` callback partitions stalled while supervision showed healthy; restarted consumers caught up by `14:38` (delays, 0 lost). | Supervision liveness hides stalled partitions; watch progress. Replay timing/dedup unreported. |
| **RabbitMQ** ([#16652, Jun 2026](https://github.com/rabbitmq/rabbitmq-server/issues/16652), v4.2.4) | `52` queues leaderless on membership change: leader start blocked on worker under shared dead-letter supervisor. | Shared recovery supervisor couples unrelated queues. Single deployment; duration unreported. |

Silent expiry loss and post-redrive duplicate purchases are contract/model derivations not documented in these cases.

## Progress and simpler alternatives

Progress requires a reachable owner, repair/disposition path, and resolution rate `> failure rate`. Watch first-attempt failures, capture time left, oldest open case, and last contiguous success/partition—DLQ arrivals warn too late ([Yanacek](https://aws.amazon.com/builders-library/avoiding-insurmountable-queue-backlogs/)), and mass redrive recreates retry storms ([`retry-with-backoff.md`](retry-with-backoff.md) / [SRE ch. 22](https://sre.google/sre-book/addressing-cascading-failures/)).

**Keep it simple:** Bounded retries for rollbackable faults; pause in place when all successors depend on the event and retention covers repair; in-transaction review flag inside one store; rebuild disposable projections from authoritative history. Separate quarantine pays off only when work matters, evidence survives, and unrelated work can proceed safely.
