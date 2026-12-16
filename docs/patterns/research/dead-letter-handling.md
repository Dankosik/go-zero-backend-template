# Dead-letter handling

[Pattern catalog](../README.md) · [Delivery profile](../../decisions/005-delivery-profile.md) · [Incident decisions](../../operations/README.md#incident-decisions)

Architectural study · 2026-12-16

**The service that owns a subscription remains accountable for its unfinished work until it can show the intended outcome or an authorized disposition.** A broker can hold the bytes, a worker can hold a delivery lease and a recovery team can take charge of the case. Each has different evidence and authority.

Moving a failed message aside lets unrelated work continue. It also creates a second delivery problem. Can the next owner find and recover the work after the first owner stops trying? Can a later message safely take effect in the meantime?

## Why an error queue exists

In [*Implementing Recoverable Requests Using Queues*, §4.2 and figure 3](https://sigmodrecord.org/publications/sigmodRecord/9006/pdfs/93605.98721.pdf#page=6) (SIGMOD 1990), Philip Bernstein, Meichun Hsu and Bruce Mann describe a transaction that rolls back both the work and the removal of its request. That protects against a crash. A poison message, one that reliably causes the handler to fail, can now restart the same transaction forever. The authors divert the request to an error queue after a bounded number of consecutive aborts. This ends the cycle on the input queue. Someone still has to resolve the request.

Gregor Hohpe and Bobby Woolf separate two decisions in *Enterprise Integration Patterns* ([first edition, Addison-Wesley, 2003](https://www.informit.com/store/enterprise-integration-patterns-designing-building-9780321200686), chapter 4, “Messaging Channels”).

* The messaging system can route work it cannot deliver to a [Dead Letter Channel](https://www.enterpriseintegrationpatterns.com/patterns/messaging/DeadLetterChannel.html). A local move avoids a network failure during the transfer.
* A receiver that got the message but cannot interpret it can route it to an [Invalid Message Channel](https://www.enterpriseintegrationpatterns.com/patterns/messaging/InvalidMessageChannel.html). The receiver knows which contract it expected.

Their [Guaranteed Delivery](https://www.enterpriseintegrationpatterns.com/patterns/messaging/GuaranteedMessaging.html) pattern gives the handoff rule. Keep the current copy until the next store accepts it durably. Saltzer, Reed and Clark explain the boundary in [*End-to-End Arguments in System Design*, §§3.1 and 3.3](https://groups.csail.mit.edu/ana/Publications/PubPDFs/End-to-End%20Arguments%20in%20System%20Design.pdf#page=6) (1984). A delivery receipt can establish who took responsibility. Only the application can establish whether it performed the requested action. These arguments address different risks. The first protects a copy in transit. The second explains why a copy arriving safely can still leave the business outcome unknown.

## One event, two responsibilities

**Hypothetical model.** A warehouse publishes numbered stock movements. Reporting counts arrivals from the envelope. Inventory reads the body and updates stock. Each has an independent subscription. The diagram shows an application-managed quarantine and a successful handoff. All participants and arrows are design assumptions.

```mermaid
sequenceDiagram
    participant B as Broker
    participant H as Reporting
    participant L as Stock ledger
    participant S as Inventory
    participant Q as Quarantine
    actor R as Recovery owner
    B->>H: Stock movement
    H-->>B: Acknowledge after commit
    B->>S: Same movement
    alt Normal delivery
        S->>L: Commit effect and ID together
        L-->>S: New or previously recorded result
        S-->>B: Acknowledge
    else Invalid or out of retries
        S->>Q: Open case with evidence
        Q-->>S: Durable receipt
        S-->>B: Release delivery
        R->>Q: Claim and review case
        alt Safe after repair
            R->>Q: Authorize one attempt
            Q->>S: Replay original event
            S->>L: Check ID and order, apply once
            L-->>S: Recorded result
            S-->>Q: Attach result to case
            Q-->>R: Report outcome
            R->>Q: Close case against result
        else Authorized to stop
            R->>Q: Record reason and authority
        end
    end
```

The warehouse owns the original fact and its identity. It keeps its publication obligation until the broker confirms storage. The broker retains the source within a finite window and tracks attempts and acknowledgments per subscription. Each subscriber acknowledges after its own commit. Reporting can finish while Inventory is still trying.

Inventory owns the stock ledger. Its designated recovery team takes custody of a case when quarantine durably accepts the evidence and assigns the work. The team can submit the work again (redrive), reconcile the outcome or record an authorized decision to stop (disposition). A platform operator can restore the queue without authority to discard a movement.

| What happens to Inventory | Decision and custody |
| --- | --- |
| A transaction deadlocks and rolls back | The broker keeps the delivery outstanding. A bounded retry after a delay can succeed. Commit and acknowledge without opening a case. |
| The body is truncated under a known, supported format | Another decode of the same bytes will fail. Preserve the bytes and a safe reason before ending delivery. If the event ID is unreadable, use the subscription and immutable source coordinates to identify the case. Ask the warehouse to reconstruct what it can establish. |
| The dependency stays offline through the last attempt | Transfer the unresolved case with its history. Exhaustion says how far delivery got. It cannot establish that the input is defective or that an earlier timed-out call had no effect. |
| The worker dies on the last delivery before it can record anything | Its own error handler cannot help. An independent observer must find the broker’s retained message or another authoritative copy. Reconcile expected deliveries against outcomes and open cases before expiry, even if an alert never arrives. |

### The missing receipt

Inventory sends movement 41 to quarantine and receives no reply. Two histories look identical to the sender.

1. **The write failed.** Releasing the source now can destroy the last copy. Keep it recoverable, retry the handoff and slow intake if storage is running out.
2. **The write committed and the reply was lost.** Repeating the transfer can create two cases. Look up or repeat the write under the same case identity. A crash after confirmation but before acknowledgment leaves the same overlap. Redelivery must find the open case or the completed result.

If the source expires, look for a self-contained quarantine copy. A saved sequence number alone can now point nowhere. If neither copy survives, reconcile the warehouse’s history with Inventory’s ledger. Reconstruct only what those records establish. Record any irrecoverable gap for an explicit decision. Expiry cannot authorize a skip.

**Safety condition derived from the model.** Until resolution, keep at least one durable, discoverable way to recover each obligation and one accountable owner. When recording the case and advancing the source can share a transaction, commit both together. Across independent stores, confirm the destination first and tolerate overlap. Apply the same rule on the return trip. A successful redrive submission still leaves execution outstanding.

## What the broker promises

The middle column summarizes published contracts. The last column gives deductions for the recovery owner.

| Boundary | Published behavior | Consequence |
| --- | --- | --- |
| Delivery and exhaustion | [JetStream’s at-least-once delivery](https://docs.nats.io/concepts/jetstream) permits redelivery after a missed acknowledgment. At the limit, [a one-time advisory](https://docs.nats.io/learn/monitoring/advisories-and-events) identifies the stream, consumer, sequence and count. Delivery of that message to that consumer stops. The body remains subject to [stream retention](https://docs.nats.io/learn/jetstream/your-first-stream). | A saved advisory can outlive its payload. Verify that every outstanding reference still resolves and capture the content while it does. |
| Attempt counting | [Google Cloud Pub/Sub](https://docs.cloud.google.com/pubsub/docs/dead-letter-topics) describes forwarding as best effort and the delivery limit as approximate. | Treat attempts as a transport signal. Maintain a separate history of recovery decisions. |
| Transfer between queues | [RabbitMQ’s default dead-letter publication](https://www.rabbitmq.com/docs/dlx) can release the source without target confirmation and lose the message. Individual message expiry can trigger routing. Expiry of the entire queue does not. [At-least-once transfer from a quorum queue](https://www.rabbitmq.com/docs/quorum-queues) retains the source until target confirmations arrive. | Retries can duplicate a transfer. Unconfirmed transfers consume source capacity and may eventually block healthy publishers. |
| Retention and return | [Amazon SQS](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-dead-letter-queues.html) counts standard queue expiry from original enqueue even though dead-letter age measures time since the move. FIFO resets the timestamp on entry. [Redrive](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-configure-dead-letter-queue-redrive.html) gives messages new IDs and can interleave them with live arrivals. | Keep the original time, logical identity and revision. A new transport ID cannot tell the subscriber whether it acted before. |
| Long-lived evidence | [Azure Service Bus](https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-dead-letter-queues) does not apply message time-to-live inside the dead-letter queue and provides no automatic cleanup there. | Plan for access, capacity and deletion even after the original request ceases to be useful. |

**Controlled reproduction.** In [NATS Server issue 7817](https://github.com/nats-io/nats-server/issues/7817), a replicated work queue produced 20 maximum-delivery advisories but retained only nine of the 20 messages in one run. The [upstream fix](https://github.com/nats-io/nats-server/commit/a07f134d51a727fa051a042233ce00a8c18374f9) addressed premature removal under work-queue retention. This report concerns versions 2.12.3 and 2.12.4. It does not establish a production loss rate or the behavior of other versions or retention policies. The useful test is to retrieve the bodies after exhaustion.

## What can pass a failed message?

**Worked example.** Adapted from [Gerardo Villeda’s inventory example, patterns 3 and 4](https://www.confluent.io/blog/error-handling-patterns-in-kafka/). Inventory starts with six units and requests replenishment below three. Movement 41 adds four units. Movement 42 removes four.

| Inventory sees | Stock history | Observable effect |
| --- | --- | --- |
| 41, then 42 | 6 → 10 → 6 | No purchase request |
| 41 quarantined, 42 applied, 41 replayed | 6 → 2 → 6 | A purchase request was already sent |

Both movements ran exactly once in both histories. Replay restores the count but cannot recall the purchase request. [Leslie Lamport’s partial order of events](https://lamport.azurewebsites.net/pubs/time-clocks.pdf#page=2) (1978) describes precedence through process order and communication. The business rule adds a reason to preserve the warehouse’s order for this item. A decision observes the intermediate state.

| Approach | Decision and state owner | Effect on later work |
| --- | --- | --- |
| Broker-managed routing | The broker acts on rejection, expiry or exhausted attempts. It can act even if the worker crashes. | Independent traffic can pass. The broker cannot infer which purchase decisions depend on 41. |
| Application quarantine | Inventory classifies failures and records the gap durably before advancing. Every worker checks the expected item revision at commit. | Hold 42 behind 41. Let unrelated items proceed. Rebuild the set of waiting items after restart before allowing new work through. |
| Pause the ordered partition | Inventory keeps its checkpoint at the last contiguous success and prevents later work already in flight from committing. | Unrelated items in that partition wait too. Other partitions can continue. Retention still runs during the pause. |

If the item key is unreadable, pause the smallest ordering boundary known to contain its successors. Preserve that decision across reassignment. If the gap cannot be filled, obtain authoritative state and reconcile intervening effects before releasing dependent work.

A version check answers a different question from duplicate detection. Suppose a projection already holds an authoritative cancellation at revision 3. Replaying a previously unseen creation at revision 1 could reopen the order. The projection can reject that obsolete update if cancellation supersedes it. A ledger that owes every movement cannot use the same shortcut.

## Where practitioners disagree

[Udi Dahan (2007)](https://udidahan.com/2007/02/15/its-poison-i-tell-you-poison/) favors retrying a deadlock later, letting other traffic proceed where order permits and moving malformed input aside before service logic runs. In [his 2008 account](https://learn.microsoft.com/en-us/archive/msdn-magazine/2008/july/building-scalable-systems-that-handle-failure-without-losing-data), he recommends immediate diversion for a deserialization failure because another attempt will fail identically. [Jason Bell (2021)](https://developer.confluent.io/learn-more/podcasts/handling-message-errors-and-dead-letter-queues-in-apache-kafka-ft-jason-bell/) points out that the schema registry itself might be offline.

The deciding assumption is whether the evidence isolates a defect in one message. If known-good inputs fail together, slow intake and investigate the shared dependency. If one payload fails reproducibly under a healthy reader, isolate that payload. Villeda’s [stop-on-error and ordered retry designs](https://www.confluent.io/blog/error-handling-patterns-in-kafka/) make Dahan’s ordering exception concrete. Preserving order for one item allows more work to proceed than preserving order for an entire partition, but requires durable knowledge of which items are waiting.

Bell also questions the cost of retaining data whose loss the owner accepts. Dahan describes feeds whose value expires during an outage. Those arguments apply to a disposable sample. A missed deadline on an accepted stock movement still leaves a discrepancy to resolve.

## Safe redrive and disposition

Hohpe and Woolf’s [Idempotent Receiver](https://www.enterpriseintegrationpatterns.com/patterns/messaging/IdempotentReceiver.html) (chapter 10, “Messaging Endpoints”) can use repeat-safe operations or remember duplicates. Adding four units requires the latter. This study uses the authors’ published excerpts from chapters 4 and 10.

Pat Helland’s [*Life beyond Distributed Transactions*, §5](https://www.cidrdb.org/cidr2007/papers/cidr07p15.pdf#page=8) (CIDR 2007, position paper) treats memory of prior effects as application state. Collin Lee and colleagues make the durability requirement precise in [*Implementing Linearizability at Large Scale and Low Latency*, §3](https://web.stanford.edu/~ouster/cgi-bin/papers/rifl.pdf#page=3) (SOSP 2015). Their remote procedure call design commits the result with the mutation, directs retries to that record and restricts when it can be discarded. A human can redrive a case long after an ordinary caller would stop retrying.

### Three deadlines to check

* **Capture.** If the source expires at noon and retries end at 11:58, discovery, retrieval and durable capture have at most two minutes. Earlier eviction can shorten that window. A pointer depends on the source until the last retrieval.
* **Resolution.** A self-contained copy buys time only while the evidence and its keys remain available. Check whether the original business action is still valid. Escalate before access or retention expires.
* **Duplicate protection.** A five-day-old case can outlive a one-day record of prior effects. Keep that record through the latest permitted delayed delivery, replay or restore. If it is gone, block automatic execution and reconcile first.

### Decisions for the recovery owner

1. **Claim the case.** Record the subscription, source position, tenant, event identity and version where known, original time, failure class, attempt history and deadlines. Allow one active recovery decision. A replacement owner must see what an interrupted attempt may have done.
2. **Protect the evidence.** Keep original bytes and immutable attributes in restricted, encrypted storage. Separate inspection, replay and discard permissions. Audit access and apply deletion rules to every copy. Use opaque references and sanitized reasons in alerts. [OWASP’s logging guidance](https://cheatsheetseries.owasp.org/cheatsheets/Logging_Cheat_Sheet.html#data-to-exclude) identifies sensitive fields. [SQS encryption semantics](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-server-side-encryption.html) show why each copy needs review. A message moved from an unencrypted source can stay unencrypted in an encrypted dead-letter queue.
3. **Resolve uncertainty.** A lost acknowledgment can hide a committed movement. Use the same logical subscriber and event identity, check immutable content and let only one concurrent attempt commit the local effect and result. Investigate conflicting bytes under one identity. A changed quantity requires a separate authorized correction linked to the original.
4. **Check external effects separately.** An outbox can remember a purchase request to send. It cannot establish that the supplier acted after a reply was lost. Query the original reference. Retry only while the supplier guarantees duplicate suppression or after proving that the earlier request had no effect and cannot complete later. Otherwise hold for investigation. [Malcolm Featonby](https://aws.amazon.com/builders-library/making-retries-safe-with-idempotent-APIs/) explains late retries and changed intent.
5. **Test a repair on a small set.** Recheck authorization and predecessor state. Send the original event only to the affected subscriber through its normal checks. If transport deduplication would suppress republication, use a targeted recovery path that preserves the original application identity. Limit replay to spare capacity. Count redrives across new transport IDs. Stop on recurrence or budget exhaustion and return the unresolved case to its owner. An archive alone cannot close it.
6. **Verify and close.** Record a committed result, confirmed earlier effect, completed compensation or authorized rejection. Record who decided, why, when and how dependents were reconciled. Check that waiting movements can now proceed.

## Production evidence

### How operators limit the scope of replay

[Ning Xia’s Uber Insurance report](https://www.uber.com/us/en/blog/reliable-reprocessing/) describes the design behind Driver Injury Protection. Independent flows have separate retries and dead-letter destinations. A consumer publishes failed work to a retry topic before advancing. Exhausted messages can return through the first retry topic. Xia explicitly requires tolerance for reordering and idempotent downstream operations. The shop and preorders in the article are illustrative.

[Monzo’s engineering account](https://monzo.com/blog/how-we-built-a-queue-on-top-of-kafka) explains why its team rejected replay to the parent topic. That would deliver the event again to groups that had succeeded. Monzo targets the affected group and can return a failed retry to its dead-letter topic. Both designs support selective recovery. Neither account establishes an atomic commit across a downstream business effect and every transfer.

### What broke in practice

**Zalando, published 2 December 2026.** [Conor Gallagher](https://engineering.zalando.com/posts/2026/12/fabric-event-streams.html) reports that a misrouted gateway returned HTTP 404 for valid requests for 26 minutes. The connector treated every client-error response as evidence of bad input. It unpacked batches into individual calls, diverted valid events to dead-letter sinks and advanced source replication slots. Throughput collapsed and database replication lag grew. Operators later replayed the events. The team reclassified unexpected 404 responses as transient. The report gives no incident date, replay count or account of ordering during recovery.

**incident.io, 18 November 2022.** A [welcome-message handler crashed the process](https://incident.io/blog/intermittent-downtime) that also served web traffic. The worker’s error handling missed the failure. Engineers purged several subscriptions with outstanding messages and disabled nonessential sources of work. Crashes stopped. The team explicitly accepted loss for best-effort events. The report does not establish a dead-letter policy or the number of valid events discarded. A handler that dies before settlement needs an independent recovery path.

**Sainsbury’s, published July 2019.** [John Pemberton](https://medium.com/sainsburys-engineering/the-postmortem-a-life-breathing-exercise-6b359db25893) describes a loss of outbound connectivity in one availability zone. Messages accumulated in a dead-letter queue and its alert failed. An engineer noticed independently. The team redirected traffic, fixed the network node and replayed the queue. Some customers missed substitution or availability emails. Groceries still arrived. The account gives no per-email reconciliation or evidence of broker loss.

**PagerDuty, 19 October 2025.** The [notification postmortem](https://status.pagerduty.com/incident_details/__POST_PG4J9N2) reports that a database upgrade interrupted scheduling from 13:57 to 14:00 UTC. Unprocessed events entered a dead-letter queue and were eventually replayed. One scheduling partition and two callback partitions stalled while supervision reported health. By 14:38 engineers had restarted the consumers, which caught up. PagerDuty reported delays and no lost notifications. The report leaves the timing of replay relative to restart and duplicate handling open.

**RabbitMQ operator report, June 2026.** [Issue 16652](https://github.com/rabbitmq/rabbitmq-server/issues/16652) describes 52 queues left without a leader during membership changes on version 4.2.4. The reporter traced the failure to a shared supervisor for dead-letter workers. Starting a new leader depended on starting one of those workers. Other queues could elect leaders. The report describes one deployment and gives no recovery duration.

**What transfers.** Zalando’s recovery path assumed isolated bad records and became a bottleneck during a shared outage. At incident.io and in the RabbitMQ report, a shared process or supervisor let failure spread. Sainsbury’s and PagerDuty show why operators need independent evidence of discovery and forward progress. None of these reports establishes loss through silent expiry or a duplicate purchase after redrive. Those are failure scenarios derived from the contracts and model above.

## Conditions for progress and simpler alternatives

Progress requires a reachable owner, a repair or disposition path and enough capacity to resolve old cases faster than new failures arrive. Watch first-attempt failures, time left to capture the source, oldest open case and the last contiguous success per partition. [David Yanacek](https://aws.amazon.com/builders-library/avoiding-insurmountable-queue-backlogs/) explains why dead-letter arrivals alone warn too late. Mike Ulrich describes how retries can sustain overload in [*Site Reliability Engineering*, chapter 22, “Addressing Cascading Failures”](https://sre.google/sre-book/addressing-cascading-failures/) ([first edition, O’Reilly, 2016](https://www.oreilly.com/library/view/site-reliability-engineering/9781491929117/copyright-page01.html)). A mass redrive can recreate that load.

Prefer a bounded retry for a short interruption with a known rollback. Pause in place when every successor depends on the failed event and retention covers repair. Within one service and one transaction, marking a work item for review can avoid a second store altogether. Rebuild a disposable projection when authoritative history reproduces every required effect. A separate quarantine path earns its cost when the work still matters, the evidence can survive and other work can safely proceed.
