# Transactional Inbox

[Pattern catalog](../README.md) · [Inbox contract](../../../internal/platform/inbox/README.md) · [Delivery decision](../../decisions/005-delivery-profile.md)

Architectural study · 16 December 2026

**A subscriber can process many deliveries and commit one local effect by making every attempt compete for the same durable receipt.** One local transaction records the event identity, changes the business state and saves any obligation to publish a follow-up.

## What a missing acknowledgement leaves undecided

Suppose Orders accepts an order for two books. Warehouse must add two units to its picking list. Sales must count one order. The broker delivers the order event **E** to Warehouse and hears nothing back. Two histories fit that silence.

* The worker died before committing. Suppressing another delivery would leave the books off the list.
* The worker committed and died before acknowledging. Repeating the addition would send someone to pick four books.

Acknowledging first can lose the work if the broker retires its only copy. Committing first preserves recovery but leaves the second possibility open. **The broker decides whether to deliver again. Warehouse decides whether to apply again, using its own durable state.** Neither the publisher’s confirmation nor the previous worker’s memory answers that question.

This is the distinction that [Saltzer, Reed and Clark draw in *End-to-End Arguments in System Design* (1984), “Delivery guarantees” and “Duplicate message suppression”](https://web.mit.edu/Saltzer/www/publications/endtoend/endtoendA4.pdf#page=5). Transport can confirm delivery to a host. Only the application knows what counts as acting on a request and whether two separately submitted messages represent one operation.

## Following one order through two subscriptions

**Hypothetical reconstruction.** The example combines a [Publish-Subscribe Channel](https://www.enterpriseintegrationpatterns.com/patterns/messaging/PublishSubscribeChannel.html) across subscribers with [Competing Consumers](https://www.enterpriseintegrationpatterns.com/patterns/messaging/CompetingConsumers.html) within Warehouse. The roles, stores, timing and lost acknowledgement are illustrative. Both Warehouse replicas share one store. Sales owns a separate store. **F** is Warehouse’s request for a shipping label.

```mermaid
sequenceDiagram
    participant B as Broker
    participant A as Warehouse 1
    participant W as Warehouse store
    participant C as Warehouse 2
    participant S as Sales and store
    participant R as Warehouse relay
    Note over B: E retained for<br/>both subscribers
    par Warehouse subscription
        B->>A: Deliver E
        A->>W: Claim E and apply order
        Note over W: Commit E receipt,<br/>two units and F
        W-->>A: Committed
        alt Normal delivery
            A-->>B: Acknowledge E
        else Lost acknowledgement
            A--xB: Acknowledgement lost
            B->>C: Redeliver E
            C->>W: Claim the same E
            W-->>C: Committed match, skip work
            C-->>B: Acknowledge this delivery
        end
        B->>B: Save Warehouse ACK
    and Sales subscription
        B->>S: Deliver E
        S->>S: Commit E and sale
        S-->>B: Acknowledge E
        B->>B: Save Sales ACK
    end
    W-->>R: Committed intent F
    R->>B: Publish F
    B-->>R: F durably accepted
```

1. **Broker acceptance.** The broker retains E and tracks each subscription separately. Receiving E in worker memory creates no durable evidence of processing. A delivery deadline can expire while that worker is still running.
2. **Local commit.** Warehouse validates E and claims its identity if available. At commit the inbox receipt, the two units and the obligation to publish F become durable together. Sales can commit before, during or after this transaction. Its receipt proves only the sale.
3. **Broker acknowledgement (ACK).** The broker records completion for one subscription when it durably accepts that ACK. If the ACK never arrives, it can redeliver. If only confirmation of the ACK is lost, the broker may already have retired the delivery. Neither case warrants undoing the order.
4. **Publication.** The diagram shows one possible schedule. The relay can start as soon as Warehouse commits, even before either ACK. If the broker accepts F but its confirmation is lost, the relay can publish F again with the same identity. A duplicate E must leave that existing obligation alone.

The last step matters even for a repeatable local update. As [Udi Dahan explains](https://udidahan.com/2012/12/31/life-without-distributed-transactions/), repeating the handler can produce two distinct outgoing messages. Simply suppressing the handler creates the opposite danger. If Warehouse commits the receipt and dies before publishing, no retry will ever create F. [Richardson’s Transactional Outbox](https://microservices.io/patterns/data/transactional-outbox.html) makes the duty to publish recoverable at the same instant that the inbox prevents another addition.

## Why racing copies cannot both win

**Deduction.** For one subscriber and event, the store allows only one transaction to create the receipt. Every addition for E must commit with that receipt. Two committed additions would require two successful creations of the same receipt. A preliminary lookup alone fails this test because both workers can read an empty inbox before either writes.

| What happens at Warehouse | What survives | What the next attempt can do |
| --- | --- | --- |
| Two replicas overlap | An in-flight claim proves nothing yet. | Wait or retry without acknowledging. If the first transaction commits, compare E with its receipt. If it aborts, compete for the claim again. |
| The worker dies before commit and the store aborts | No receipt, units or F | Claim and apply E. A receipt committed separately first would have hidden the missing work. |
| The worker dies after commit, before ACK | Receipt, two units and one intent F | Verify a matching receipt, skip all three writes and acknowledge. Delaying the receipt until a later transaction would allow another addition. |
| The store’s commit reply disappears | Either all three facts or none | Leave E eligible for retry. Resolve through the authoritative store using the original identity. A timeout or stale read cannot establish rollback. |

[Particular’s comparison of concurrency modes](https://docs.particular.net/persistence/sql/outbox) illustrates two ways to enforce the rule. Claiming first can block a competitor before it runs the handler. Checking at commit can let both handlers run and roll one back. The observable guarantee concerns **committed effects**. Counting handler invocations gives the wrong answer in the second design.

An expired lease lets a replacement start. It cannot stop the old worker from resuming. [Martin Kleppmann’s analysis of fencing](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html) explains why the resource must reject stale writes when ownership matters. A unique receipt excludes another commit for E. It cannot decide whether a different event, such as a cancellation, should supersede the order. That requires an independent business rule.

## What the ACK means in three designs

The [planned delivery profile](../../decisions/005-delivery-profile.md) uses the first design. The alternatives move responsibility for recovery.

| When the subscriber acknowledges E | Durable evidence at that point | Who recovers a crash? |
| --- | --- | --- |
| After the business commit, as in [Richardson’s Idempotent Consumer](https://microservices.io/patterns/communication-style/idempotent-consumer.html) with an outbox | Receipt, business effect and pending F | The broker retries unacknowledged input. An independent relay recovers F even when E is retired. |
| After storing the input, as in [Oskar Dudycz’s staged inbox](https://event-driven.io/en/outbox_inbox_patterns_and_delivery_guarantees_explained/) | A complete, uniquely identified pending event. The books may still be missing. | The subscriber now owns a durable queue. Local workers must claim pending work, retry failures and quarantine bad inputs. They commit completion, units and F together. |
| After sending saved outputs, as in [Particular’s two phases](https://docs.particular.net/nservicebus/outbox/) | Business commit followed by a record of dispatch | Redelivery resumes unfinished dispatch without repeating the mutation. A crash between sending F and marking it sent can repeat F. |

Staging can shorten the time a slow handler holds a broker delivery. It also makes an empty broker queue compatible with a growing local backlog. In the third design, unavailable output can keep the input outstanding. To find a stall, inspect the age of the oldest unfinished work at the component that still owes it.

[Alpern and Schneider’s distinction between safety and liveness](https://www.cs.cornell.edu/fbs/publications/DefLiveness.pdf) separates the promises.

* **Safety** requires stable identities, one authority for competing claims across replicas and failover, atomic durable writes, and retention of the evidence. Every writer applying E must honor the decision. A stopped subscriber can satisfy *at most one* forever.
* **Progress** requires that an eligible event remain recoverable, that a healthy worker eventually gets a turn, that abandoned claims resolve and that the store can eventually commit. Bound repeated failures so one bad input cannot monopolize capacity. Someone must recover exhausted work or explicitly account for its omission. Only successful processing adds *at least one*. Retiring the delivery and publishing F each require further progress.

## Which deliveries count as the same event?

The subscriber names the effect. The producer names the occurrence. Together they identify the decision.

* **Scope.** A replica name would permit both Warehouse workers to win. A global processed flag would let Warehouse suppress Sales. Keep the logical name across compatible deployments. A new name opens a fresh history and can repeat work against an existing store.
* **Occurrence.** Preserve E across publisher retries, broker deliveries, worker handoffs and manual replay. Include the producer or tenant namespace when identifiers are unique only there. An order number could cover both placement and cancellation. A fresh delivery token could describe a retry of the same placement.
* **Conflicting reuse.** Bind the receipt to the original subject, immutable event attributes and a digest of the original payload, excluding delivery metadata. If E now says three books, preserve the original decision and durably quarantine the conflict before retiring the delivery. The producer must help resolve it. A race decides which valid-looking copy commits first. It cannot determine which quantity was true.

In [*Making retries safe with idempotent APIs*](https://aws.amazon.com/builders-library/making-retries-safe-with-idempotent-APIs/), Malcolm Featonby explains why identical inputs can express two intended operations and why Amazon checks changed parameters under a reused token. Quarantine is the asynchronous policy proposed here. Conversely, if Orders emits two fresh identities for one purchase, the inbox admits both. Preventing that requires recognition of the original request or a business constraint.

## Retention and restore

**Keep the evidence until the last permitted replay can arrive.** Count from first commit through publisher outages, broker backlog, delayed retries, quarantine, operator replay and recovery from backups. Delays can accumulate. A copy parked for a week and then queued for two days can arrive nine days later. Once a receipt expires, a duplicate looks new. If evidence is bounded, route older deliveries to reconciliation. They might also be legitimate first arrivals.

Pat Helland argues that processing history must follow a moving entity and that applications often have to remember it themselves in [*Life beyond Distributed Transactions*, CIDR 2007, §5](https://www.cidrdb.org/cidr2007/papers/cidr07p15.pdf#page=7). Collin Lee and colleagues show how infrastructure can take on that work in [*Implementing Linearizability at Large Scale and Low Latency*, SOSP 2015, §§2–3](https://web.stanford.edu/~ouster/cgi-bin/papers/rifl.pdf#page=3). Their RPC system moves completion records with objects and checks client leases to exclude expired retries. The difference is control over routing and who may retry. A timer alone gives no such proof when operators can replay an archive.

### When the broker remembers more than Warehouse

Suppose both subscribers committed and acknowledged E, and the carrier issued the label requested by F. Warehouse alone restores yesterday’s snapshot. Sales still counts the order and the label still exists.

| Recovered state | Consequence |
| --- | --- |
| Warehouse predates E, broker progress includes E | Ordinary delivery has stopped. Without replay the order is missing locally. A queue that deleted E on acknowledgement needs another source, such as an archive. |
| The broker rewinds further than Warehouse | Overlapping input is safe only while receipts for that interval survive. Applying missing events can recreate requests that other systems already honored. |
| Units survive but the receipt is missing | Replaying E can add two more units. |
| Receipt survives but the units are missing | A correct duplicate check now suppresses needed repair. |

A consistent snapshot prevents the last two splits while the evidence is retained. It cannot roll back independent systems. Martin Kleppmann explains the need to align a snapshot with subsequent changes in [*Making Sense of Stream Processing*, first edition, O’Reilly, 2016, ch. 3, pp. 85–86](https://martin.kleppmann.com/papers/stream-processing.pdf#page=95).

**Recovery deduction.** Stop old writers and outbound dispatch. Restore business state, receipts and pending intents to one point. Compare it with the affected subscription’s progress. Recover the missing history and replay under the original identities in isolation. Recover F’s original identity too. Generating a fresh one on replay would bypass downstream checks. Reconcile already published requests and carrier outcomes before releasing pending work. If the interval or identities cannot be reconstructed, report the gap and hold uncertain work for investigation.

### The carrier owns the last decision

Suppose Shipping consumes F. Calling the carrier before the local commit risks an orphan label on rollback. Calling after commit without saving an obligation risks losing the label entirely. A crash before the call leaves a processed receipt that makes redelivery skip the handler.

Even with a durable obligation, the carrier can issue the label and lose its reply. Preserve a stable reference for each distinct remote operation before the first call. The carrier must recognize retries for the entire retry period or provide a way to resolve the operation conclusively. An empty lookup while an earlier attempt may still complete is insufficient. After the provider forgets its key, hold uncertain work for reconciliation. Blind retry risks two labels and abandonment risks none.

This follows Štěpán Davidovič’s analysis of an interrupted job launch in [*Site Reliability Engineering*, first edition, O’Reilly, 2016, ch. 24, “Resolving partial failures”](https://sre.google/sre-book/distributed-periodic-scheduling/#resolving-partial-failures). His scheduler can favor a missed launch when duplication is harder to repair. Retrying E is safer because Warehouse controls the effect and its evidence.

## What production accounts establish

### Grab repeated a step that had already awarded benefits

**Reported failure.** Michel Parreno and Theodore Felix Leo describe missing and double benefits in [their GrabUnlimited account (2024), figures 4 and 8](https://engineering.grab.com/turbocharging-grabunlimited-with-temporal). SQS assigned work to competing workers. Grab kept membership state in its database. The authors illustrate how a worker generated a key and requested two awards from Reward. If the second call failed, a queue retry restarted the whole handler. The new key made the first award look like new work even though Reward supported idempotency.

**Reported change.** The replacement workflow retained distinct keys and progress for each step. A retry could resume at the second award. Grab also describes cancellation racing a renewal after a five-minute lock expired. The team serialized those operations for a membership.

**What transfers.** Remembering one incoming identity cannot describe partial success across two remote effects. Each award needs its own durable identity and outcome. Cancellation and renewal are different operations, so suppressing repeated deliveries alone cannot resolve their race. The report illustrates the failure sequence without publishing an individual message trace or Reward’s retention period.

### Segment used the output log to settle uncertainty

**Measured inputs.** [Amir Abu Shareb’s 2017 report](https://www.twilio.com/en-us/blog/insights/exactly-once-delivery#theproblem) puts duplicate events at about **0.6%** of Segment’s input over four weeks. Clients could miss the service’s reply and submit again. This measures repeated submissions at the public API. It gives no rate for broker redelivery.

**Reported design.** [Kafka retained the input and partitioned it by message identity](https://www.twilio.com/en-us/blog/insights/exactly-once-delivery#kafka-topology). A worker checked a persistent local index. On a hit it advanced the input position without publishing. On a miss it recorded the key and published to an output topic. Input progress required a durable local log entry. The three writes were separate. After a crash or broker error the worker [consulted the output topic and repaired discrepancies](https://www.twilio.com/en-us/blog/insights/exactly-once-delivery#reading-the-output-topic). The team reported [four weeks of history](https://www.twilio.com/en-us/blog/insights/exactly-once-delivery#inproduction), but [size-based eviction could shrink that below a day](https://www.twilio.com/en-us/blog/insights/exactly-once-delivery#deletion-sizebound-not-timebound).

**What transfers.** A recorded key could survive a failed publication. Segment could check the actual output log because publication was the effect in question. That log cannot prove Warehouse added the books. Capacity also determines how much retry history a service can promise.

### Google documents the broker handoff and a receiver’s durable state

**Service contract.** [Zeeshan Khan describes Pub/Sub redelivery after a missed deadline or lost ACK](https://cloud.google.com/blog/products/data-analytics/handling-duplicate-data-in-streaming-pipeline-using-pubsub-dataflow). In [Dataflow’s exactly-once processing mode](https://docs.cloud.google.com/dataflow/docs/concepts/streaming-with-cloud-pubsub#exactly-once-processing), the receiver acknowledges after the first group of processing steps has persisted its results. It filters a repeated delivery by broker message identity. A fresh publication can carry a different identity and pass that check. [Dataflow’s account of exchanges between workers](https://docs.cloud.google.com/dataflow/docs/concepts/exactly-once#streaming-shuffle) describes a receiver catalog of committed identities and persistent checkpoints that keep outgoing records stable across retries. The broker can receive its ACK while later stages still owe work.

**Published design.** A separate Google system makes the atomic boundary explicit. Tyler Akidau and colleagues report [MillWheel deployments including billing pipelines, §8.4](https://research.google.com/pubs/archive/41378.pdf#page=10). With duplicate detection and [strong productions, PVLDB 2013, §§6.1–6.2](https://research.google.com/pubs/archive/41378.pdf#page=6), a receiver commits the input identity, per-key state and pending outputs together. It acknowledges the sender, then sends the saved outputs. A retried input gets another acknowledgement. The store rejects stale writers when ownership moves.

**What transfers.** MillWheel’s upstream worker owns retries in place of a separate broker. Its framework can establish when internal senders have stopped retrying and reclaim old identities. Warehouse needs comparable evidence for every replay path it allows. The paper cannot establish the exact storage transaction used by Dataflow’s Pub/Sub connector.

### Uber gave independent consumers the same result identity

**Reported design.** In [Uber’s account of ad event processing (2021), “Exactly-Once” and “Data Cleansing”](https://www.uber.com/us/en/blog/real-time-exactly-once-ad-event-processing/), Jacob Tsafatinos and colleagues describe deduplicating input in keyed state. Checkpoints aligned Kafka input positions with committed aggregate output. On recovery a job could recompute work while readers ignored incomplete output. The budget service used the aggregate identifier as an idempotency key. The analytics store updated the matching record, and the data warehouse used the identifier to remove duplicates.

**What transfers.** The stream coordinates visibility. Each consumer still decides what a repeat means. Uber identifies delayed budget updates as a risk when aggregation stalls. The account gives a checkpoint interval, without establishing a minimum per-event delay, the budget service’s internal transaction or identity preservation across an independent historical rebuild.

## When a smaller design suffices

Gregor Hohpe and Bobby Woolf distinguish explicit duplicate detection from choosing a repeatable operation in their [Idempotent Receiver summary](https://www.enterpriseintegrationpatterns.com/patterns/messaging/IdempotentReceiver.html). The channel and endpoint patterns here use the authors’ online summaries for [*Enterprise Integration Patterns*, first edition, Addison-Wesley, 2003, chapters 4 and 10](https://www.informit.com/store/enterprise-integration-patterns-designing-building-9780321200686). [Richardson’s worked examples](https://microservices.io/post/microservices/patterns/2020/10/16/idempotent-consumer.html) show how the business object can carry the evidence itself. Dahan’s warning about follow-ups tests the same idea over the entire observable effect.

| Mechanism | Sufficient condition | Counterexample |
| --- | --- | --- |
| Broker suppression | The only unwanted effect is a duplicate enqueue within the broker’s limits. [SQS FIFO suppresses matching send retries for five minutes](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/FIFO-queues-exactly-once-processing.html). | One stored message [can become available again after a worker crash](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-visibility-timeout.html). |
| Naturally idempotent change | Sales needs only the set of orders ever accepted. Adding an existing member leaves that set unchanged. | Incrementing a counter or creating a fresh F on each attempt makes repetition visible again. |
| Evidence in business state | A permanent picking entry per order line proves acceptance if creation and follow-up share one commit. | Deleting the entry after packing erases the evidence. A late copy could reopen the order. |
| Ordered checkpoint | Save output and the complete processed prefix together, as in [LinkedIn’s batch load, Kreps, Narkhede and Rao (2011), §§3.3–4](https://www.microsoft.com/en-us/research/wp-content/uploads/2017/09/Kafka.pdf#page=4). | A position cannot recognize E republished at another position. Advancing past a gap can skip a required addition. |

**Ordering matters.** Extend Richardson’s balance example. Setting a balance to 80 twice leaves 80. If a newer update sets it to 60 in between, repeating the old assignment restores 80. A newer complete snapshot can supersede an older one under a revision check. Seeing revision 12 first does not justify dropping an unseen increment at revision 11. [Monzo’s queue design (2024)](https://monzo.com/blog/how-we-built-a-queue-on-top-of-kafka) allows concurrent completion while holding the committed position behind unfinished work. It bounds how far workers can run ahead and isolates retries by consumer group.

**What “exactly once” covers.** [Neha Narkhede and Guozhang Wang](https://www.confluent.io/blog/exactly-once-semantics-are-possible-heres-how-apache-kafka-does-it/) describe committing input positions, intermediate state and output together within a stream processor. [Tyler Treat’s response](https://bravenewgeek.com/you-cannot-have-exactly-once-delivery-redux/) disputes calling that single delivery while accepting the processing result. The deciding question is which changes participate in the atomic operation. In [*Online Event Processing* (2019), “Aside: Exactly-once semantics”](https://martin.kleppmann.com/papers/olep-cacm.pdf#page=4), Kleppmann, Beresford and Svingen explain why rewinding a stream cannot roll back an independent database.

**Decision.** Use a transactional inbox when a repeat would change the outcome, deliveries can overlap or recur independently, and no existing business fact or checkpoint proves completion. The cost is a durable decision per identity, contention on duplicates and a recovery obligation for that history.

**Evidence gap.** The reports establish repeated inputs, retry failures and deployed recovery mechanisms. None traces an actual lost ACK from a committed business change to a competing replica’s decision in this exact topology. The order histories are deductions from the model. The [verification plan](../../../tests/README.md#minimum-failure-matrix) describes the evidence still needed for the template.
