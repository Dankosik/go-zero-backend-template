# Transactional Outbox

[Pattern catalog](../README.md) · [Publication design](../../../internal/platform/outbox/README.md) · [Delivery decision](../../decisions/005-delivery-profile.md)

Architectural study · 2026-12-16

**Commit the state change and the obligation to publish it in the producer’s own transaction.** A relay can then deliver the recorded message after a crash. A success reply to the caller confirms the local decision. Broker acceptance and each subscriber’s effect have their own evidence.

## Why two writes leave a gap

Suppose Orders accepts an order for two books. Warehouse must add two units to its picking list and Sales must count one order. Both can wait. Neither can silently miss a placement. This example, the diagram and the outage calculations below are hypothetical.

| First durable write | Interruption | What survives |
| --- | --- | --- |
| Orders commits, then tries to publish | The process dies before sending. | A real order with no durable indication that publication is due. The broker has nothing to retry. |
| The broker accepts, then Orders tries to commit | The transaction aborts. | Warehouse may schedule work for an order that never existed. Rolling back Orders cannot recall the message. |

Sending inside an open database transaction still puts broker acceptance first. Waiting for a post-commit callback still puts the store first. [Brandur Leach describes both failures](https://brandur.org/job-drain) for background jobs. Even without crashes, concurrent writers can reach two destinations in opposite orders, as Martin Kleppmann shows in [*Making Sense of Stream Processing*, first edition, O’Reilly, 2016, ch. 2, pp. 45–53](https://martin.kleppmann.com/papers/stream-processing.pdf#page=55).

Orders instead decides which transition wins and records an immutable event **E** alongside the order in its outbox. E carries a stable identity, the order identifier, its revision, the intended destination and the facts subscribers need. A relay reading only the current order later could see a cancellation and have no way to recover the original quantity.

Both writes must fit the store’s actual atomic boundary. Every writer, including a bulk importer, must create the required intent or abort the change. The transaction cannot detect that a writer forgot the second write. An uncertain reply to the caller is a separate problem. Orders must recognize a repeated command or it can create two orders with two valid event identities.

## From one local commit to two independent effects

This sequence combines Chris Richardson’s [outbox](https://microservices.io/patterns/data/transactional-outbox.html) and [idempotent consumer](https://microservices.io/patterns/communication-style/idempotent-consumer.html) patterns. The business roles, timing and crash point are illustrative. Each subscriber lane includes its own store. Read the three branches below **B** as concurrent.

```mermaid
sequenceDiagram
    participant O as Orders
    participant D as Orders store
    participant R as Relay
    participant B as Broker
    participant W as Warehouse
    participant S as Sales
    O->>D: Accept order and record E
    Note over O,D: L · Local commit of both
    D-->>O: Order saved
    R->>D: Read committed intents
    D-->>R: E
    R->>B: Publish E
    Note over B: B · Broker accepts E
    par Relay progress
        B-->>R: Acceptance receipt
        Note over R,B: Crash here leaves E pending
        R->>R: P · Persist progress
    and Warehouse subscription
        B->>W: Deliver E
        Note over W: Cw · Commit picks + E’s ID
        W-->>B: Acknowledge
    and Sales subscription
        B->>S: Deliver E
        Note over S: Cs · Commit count + E’s ID
        S-->>B: Acknowledge
    end
```

After **L**, the relay can read E. At **B**, the broker accepts responsibility under its durability and retention contract. Writing to a connection proves less than that. The relay owns **P**, the durable record of confirmed publication, wherever it is stored. In this model B and P are separate decisions.

The broker can dispatch E as soon as it accepts it. **Cw** and **Cs** can each precede P. Each subscriber acknowledges only after committing its effect. Orders would need a separate result from Warehouse to promise that picking was scheduled.

### The relay vanishes between B and P

Suppose Warehouse commits but its acknowledgement is lost. Sales is offline. The relay receives the broker’s receipt, then dies before saving progress. Its knowledge of acceptance dies with it.

| Participant | What the surviving evidence establishes |
| --- | --- |
| Orders and its store | L committed. The outstanding intent alone cannot say whether the broker accepted E or either subscriber acted. |
| Replacement relay | Its checkpoint excludes E. It sees the same durable state as if the first send had never reached the broker. |
| Broker | It accepted E. It cannot infer P from sending a receipt. The missing Warehouse acknowledgement is consistent with a crash before Cw or a lost reply after Cw. |
| Warehouse | Its store proves it applied E. It knows neither Sales’ outcome nor the relay’s progress. |
| Sales | It has no local effect yet. Silence cannot distinguish an unpublished event from a delayed delivery. |

Skipping E loses it in the history where the first send failed. Retrying E can duplicate it in the history where B happened. Saving P before B would recreate the loss window. The replacement therefore retries with the original identity and content. An empty lookup in a broker with finite retention cannot prove the first attempt failed.

If a destination can atomically record the publication and the relay’s position, a replacement that can trust that position can resolve this particular ambiguity. Even then, **a second failure window remains between consumer commit and acknowledgement**. In this example Warehouse can receive E again even if the relay never sends twice.

### Who makes replay safe?

The [end-to-end argument of Saltzer, Reed and Clark, pp. 5–6](https://web.mit.edu/saltzer/www/publications/endtoend/endtoend.pdf#page=5) explains why transport deduplication alone cannot protect the picking list. Warehouse makes the first successful attempt commit both the picks and the record of E. Concurrent attempts must compete for that same decision. Recording E first risks skipping the work. Recording it later risks picking four books. On replay Warehouse acknowledges without adding books, while Sales can still count the order once.

* **Keep identity scoped to the effect.** Each subscription remembers the event for as long as it can be replayed, including manual recovery. A finite broker duplicate window cannot cover later replays. The same identity with different content is a conflict to investigate.
* **Carry the guarantee across the next hop.** If Warehouse must announce that picking was scheduled, it becomes a producer. Commit the incoming identity, the picks and the outgoing intent together. Otherwise a crash can leave Warehouse suppressing the very retry that would have sent the follow-up. [Udi Dahan](https://udidahan.com/2012/12/31/life-without-distributed-transactions/) also shows how retrying a handler can generate entirely new message identities. [Particular’s two-phase description](https://docs.particular.net/nservicebus/outbox/) illustrates persisting outgoing messages before dispatch.
* **Respect the next owner’s boundary.** A carrier booking lies outside Cw. If its reply is lost, the carrier must recognize a stable booking reference or provide a way to reconcile the outcome before another booking is safe.

## What the transaction proves

[Alpern and Schneider’s distinction between safety and liveness](https://www.cs.cornell.edu/fbs/publications/DefLiveness.pdf) separates two claims in [Richardson’s publication guarantee](https://microservices.io/patterns/data/transactional-outbox.html).

**Safety.** Atomicity couples the change to E. Isolation keeps aborted intents invisible to the relay. Recovery must preserve a publishable copy until acceptance is established. A permanently stopped relay can satisfy these conditions while publishing nothing.

**Progress.** At-least-once publication requires a relay that recovers, reclaims abandoned work and fairly retries each unresolved intent. The data must remain readable and the broker and network must eventually stay available long enough for an attempt to succeed. A lost receipt may require further attempts to establish P. Eventual application also depends on each subscription retaining the message and each subscriber recovering. These conditions give no delivery deadline.

### What distributed commit would change

If the store and broker can enlist in one distributed transaction, they can agree on one outcome for the order and the enqueue. In classic two-phase commit the coordinator can choose commit only after both participants have prepared. A prepared participant may have to hold resources and wait if the coordinator fails. [Jim Gray and Leslie Lamport, *Consensus on Transaction Commit*, §§2–4](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/02/tr-2003-96.pdf#page=8) show how replicated coordination can tolerate coordinator failures while still requiring all participants to prepare for success.

If the broker is unreachable before preparation, that joint transaction cannot succeed during the outage. With an outbox, Orders can keep committing while it can safely retain the obligations. The price is an interval in which the order exists and the broker has no message. Neither arrangement includes independent future consumer commits in the producer’s decision.

## Two relays under the same outage

For this comparison, assume a **stronger ordering requirement** than the [template’s independent delivery design](../../decisions/005-delivery-profile.md). Orders serializes changes to each order and assigns consecutive event revisions. The broker must first accept placement before it accepts cancellation for that order. Unrelated orders may proceed concurrently. Both relays face a six-hour broker outage while writes continue, capacity for 24 hours of recoverable source history at the assumed load, identical downstream retention and a possible crash before P.

| Question | [Polling publisher](https://microservices.io/patterns/data/polling-publisher.html) | [Transaction-log relay](https://microservices.io/patterns/data/transaction-log-tailing.html) |
| --- | --- | --- |
| How does it find E? | Revisit committed, unfinished intents. Polling adds read traffic and discovery delay. | Decode committed insertions of explicit intents from a change stream. Exclude aborted work. |
| What establishes order? | Claim only the earliest unfinished revision for an order. Hold cancellation while placement awaits confirmation. | A commit-ordered stream supplies the sequence within one source. Preserve it through dispatch and retries by waiting for confirmation before sending the next revision of that order. |
| What proves progress? | Mark individual intents complete after acceptance. Reclaim abandoned claims. A paused worker can resume after its claim expires and still send a duplicate. | A single checkpoint must cover a complete sequence of accepted events. With parallel sends, an earlier gap prevents advancing this checkpoint even if later sends succeed. |
| What consumes space? | Pending intents accumulate. Reading, updating and reclaiming them competes with business traffic during recovery. | The source may have to retain whole log segments, including unrelated writes. A quiet outbox can coexist with rapid disk growth. |
| What must survive failover? | The winning writes and uncompleted intents. Losing only completion records causes replay. | The winning writes, a usable restart position and the history it references. A surviving cursor alone cannot recreate missing log segments. |

### Where ordering can break

**Allocation order.** A transaction obtains outbox number 41. Another obtains 42 and commits first. A poller that sees 42 and thereafter reads only higher numbers permanently skips 41. As [Oskar Dudycz explains](https://event-driven.io/en/ordering_in_postgres_outbox/), the gap could equally be a rollback. A fixed delay fails if the earlier transaction runs longer. Revisiting unfinished work prevents that loss. Waiting for all older transactions to finish can instead delay unrelated orders.

**Commit and publication order.** [Gunnar Morling favors log capture](https://www.morling.dev/blog/revisiting-the-outbox-pattern/#_polling_vs_log_based_cdc) to observe commit order without polling. That advantage ends where independent streams or concurrent sends can race. Even an ordered reader can publish cancellation first if it dispatches both revisions and the placement attempt times out.

**Effect order.** Richardson requires ordered publication per entity. Pat Helland’s [*Life beyond Distributed Transactions*, CIDR 2007, §§3 and 5](https://www.cidrdb.org/cidr2007/papers/cidr07p15.pdf) explains why receivers must expect retries and reordering as entities move. These positions address different boundaries. If Warehouse needs every transition, it must hold revision 2 until it recovers revision 1. A replica that needs only the latest complete state can instead accept revision 2 and reject stale snapshots. An event identity alone cannot detect a missing predecessor.

### What must survive recovery?

**A consistent history.** Suppose a primary exposes L, the broker accepts E, then a lagging replacement becomes authoritative without L. Subscribers can act on an order absent from the recovered store. Both relays face this risk. To exclude it, the commit exposed for publication must survive the failures the system promises to tolerate. After an inconsistent restore, stop affected effects, compare source history, broker evidence and consumer records, then reconcile before replay. A stale sender must also lose authority to advance progress.

**A copy of every required transition.** [Morling describes removing an intent immediately](https://www.morling.dev/blog/revisiting-the-outbox-pattern/#_housekeeping) when the decoder still exposes its insertion. This shifts recovery onto retained history. If the log expires, a surviving intent archive can bridge the gap. A snapshot showing only “cancelled” cannot recover the original quantity. [Kleppmann, ch. 2, pp. 61–62](https://martin.kleppmann.com/papers/stream-processing.pdf#page=71) explains the complete sequence required by a single checkpoint. [Chapter 3, pp. 85–88](https://martin.kleppmann.com/papers/stream-processing.pdf#page=95) explains how to align a snapshot with subsequent changes.

### Who repairs a stall?

[David Yanacek’s account of queue backlogs at Amazon](https://aws.amazon.com/builders-library/avoiding-insurmountable-queue-backlogs/) describes why age and spare capacity matter. In our example, 100 new events per hour leave 600 pending after six hours. At 150 distinct confirmations per hour, only 50 per hour drain the backlog. Catch-up takes another 12 hours. This fits the assumed 24-hour capacity, provided the workload stays within the estimate and old work gets served. At 100 confirmations per hour the backlog never shrinks, even though individual events may still progress.

| Signal | Owner and action | Evidence of recovery |
| --- | --- | --- |
| Oldest unconfirmed intent ages or a claim stalls | The producer’s relay operator reclaims work, retries transient failures and paces replay. Store and broker operators restore the failed dependency. Limit new admissions before storage runs out. | Confirmed progress covers the affected keys and retained history is safe to reclaim. |
| One intent repeatedly fails | The producer’s domain owner checks the payload and destination. Preserve the original and the failure evidence. If it moves to quarantine, confirm durable custody before advancing the source cursor. Hold dependent revisions where order matters. | Replay unchanged after repair, or record an authorized disposition. Quarantine and abandonment are distinct from successful publication. |
| Publication succeeds but a subscriber falls behind | The subscriber owner checks missing revisions and replay limits, recovers the gap and verifies local effects. | Each required effect is accounted for. An empty outbox alone cannot establish this. |

If publication evidence is ambiguous, preserve E’s identity. If the business fact itself must change, issue an explicit correction. Reusing an identity for changed content can cause a subscriber to suppress the correction. If history has expired and no authoritative copy remains, record the gap and reconcile what can still be established. Advancing a cursor cannot recover the missing facts.

## What production teams actually committed

The following accounts describe different failure boundaries. Each comparison with Orders is a deduction. The reports offer no common benchmark or transferable recovery deadline.

### Kuper Tech committed an order and an outbound message

[Misha Merkushin’s account on Kuper’s engineering blog](https://habr.com/ru/companies/kuper/articles/819803/) reports lost orders between the storefront and fulfillment despite retries. The storefront saves order details and a message together. A separate process polls and retries publication to a broker. During migration the team dispatched orders over both transports before retiring the old path.

In [the author’s English version, June 2024, “Inbox Pattern” and “Scaling”](https://dev.to/bibendi/transactional-outbox-from-idea-to-open-source-34ia), Kuper records a unique inbox entry using the outbound message identity. Another worker performs the business operation. This separates durable receipt from Cw. Merkushin describes exactly-once processing. Uniqueness establishes at most one inbox admission per identity. The report leaves open whether the worker commits its effect with completion and exactly how broker acceptance relates to the relay checkpoint.

### Zalando distinguished source progress from delivery

[Conor Gallagher’s 2026 account of Fabric Event Streams](https://engineering.zalando.com/posts/2026/12/fabric-event-streams.html) describes replaceable connectors reading source changes, publishing batches to an event bus and recording progress at the source. In June 2023, a bus outage lasted three hours and twenty minutes. Connectors repeatedly restarted. Gallagher reports that streams resumed without event loss. He separately describes retained logs filling a database disk and forcing an emergency failover. [His 2025 account](https://engineering.zalando.com/posts/2025/12/contributing-to-debezium.html) explains why the team trusted the source position across failovers and how even quiet streams could retain unrelated writes.

In another incident, a routing error caused valid requests to fail for 26 minutes. Connectors classified the events as invalid, advanced the source position and diverted them for later replay. **A cursor that can advance after diversion or deliberate discard has a different meaning from P in the diagram.** Operators need the outcome for each affected event before declaring publication complete.

The platform report describes outbox payloads and transport recovery. It does not specify every producer’s transaction. A [separate 2022 account by Matthias Michael Döpmann and Olaf Hülscher](https://engineering.zalando.com/posts/2022/02/transactional-outbox-with-aws-lambda-and-dynamodb.html) describes a payments service committing a data change. A relay later constructs the event from before and after images. Fallback replay can reorder publications. The service relies on the recorded change containing enough information to derive the event.

### Sentry and Netflix committed different kinds of work

[Mark Story describes Sentry’s replication design](https://blog.sentry.io/designing-sentrys-cross-region-replication/#outboxes-4). The source change and a replication task share a transaction in the same database partition. A worker calls the destination directly. Tasks for the same object and category can be combined because the replica needs current state. Story also [reports slow, uneven webhook delivery](https://blog.sentry.io/designing-sentrys-cross-region-replication/#problems-along-the-way-9) when remote calls outlasted the transaction holding the task lock. Sentry moved that workload.

[Netflix’s Maestro team](https://netflixtechblog.com/100x-faster-how-we-supercharged-netflix-maestros-workflow-engine-028e9637f041) describes updating workflow state and inserting a job in one transaction. A local worker gets an immediate notification after commit. A periodic scan requeues expired work and a restart rebuilds the queue. The worker deletes the record after success. Here the post-commit notification only reduces latency. Losing it costs time because the obligation already exists. The internal job needs a worker, while Orders needs two independent subscriptions.

### Zapier committed event intake

[Sugat Mahanti’s 2026 report on Zapier’s Events API](https://zapier.com/blog/lessons-from-using-outbox-pattern-at-scale/) describes validation followed by a durable local write of the event identity, key, time, payload and status. A poller published pending events and removed them after broker acknowledgement. Zapier continued accepting traffic during broker failures but saw slower restarts when large backlogs made storage maintenance more expensive.

This protects events from intake onward. A caller that commits an order and crashes before submitting the event still has the original dual-write problem.

## When to simplify

**One owner can do the work.** Finish it in the original transaction if feasible. If it can wait, one durable local job may suffice. Brandur Leach’s [2015 account of queue slowdown](https://brandur.org/postgres-queues) explains the contention behind his [2017 staged drain](https://brandur.org/job-drain#transactions-as-gates), which forwards jobs in batches. In [2023 he reconsidered direct database queues](https://brandur.org/river), citing fewer competing processes, improved storage behavior and the operational value of one dependency. Richardson and Leach agree on atomic enqueue. Their recipients differ in whether one worker can fulfill the whole obligation.

**Only current state matters.** A periodic refresh or a change stream plus snapshot repair may suffice. In [*DBLog*, algorithm 1](https://arxiv.org/pdf/2010.12597#page=4), Andreas Andreakis and Ioannis Papapanagiotou bracket a snapshot chunk with markers in the source log and omit snapshot rows changed between those markers. This lets newer changes take precedence. It cannot reconstruct business decisions that left no surviving evidence.

That distinction explains a disagreement about log capture. In [*.NET Microservices*, web edition v7.0](https://learn.microsoft.com/en-us/dotnet/architecture/microservices/), Cesar de la Torre, Bill Wagner and Mike Rousos [warn about inferring business meaning from low-level changes, ch. 6, figures 6-22 and 6-23](https://learn.microsoft.com/en-us/dotnet/architecture/microservices/multi-container-microservice-net-applications/subscribe-events#designing-atomicity-and-resiliency-when-publishing-to-the-event-bus). Morling’s relay can read an explicit intent the producer has already defined. Choosing what to record and choosing how to relay it are separate decisions.

**The caller needs a different promise.** A refresh hint can be best effort if losing it is harmless. If success requires the warehouse’s decision, wait for that decision or expose a pending outcome. A faster relay cannot turn L into proof of Cw.

Use the outbox when a required publication must survive the caller and the producer process, delay is acceptable, and an owner can recover stalled work. The deciding question is what a replacement can learn after a crash. It needs enough evidence to recover each obligation, and every effect owner needs enough evidence to recognize a replay.

## Limits of the evidence

The cited systems do not establish how long another workload can tolerate an outage, how often it will see duplicates or which effects survive independent restores. Those claims require measurements of retained history, useful recovery throughput and subscriber replay behavior. The [repository failure matrix](../../../tests/README.md) describes checks for its planned delivery path. This study reports no execution of that path.

For Richardson’s [*Microservices Patterns*, first edition, Manning, 2018](https://www.manning.com/books/microservices-patterns), the available [chapter 3 preview](https://livebook.manning.com/book/microservices-patterns/chapter-3) covered the introduction and outline. Detailed claims above use his public pattern descriptions.
