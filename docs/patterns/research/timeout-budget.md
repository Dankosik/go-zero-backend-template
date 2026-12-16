# Timeout budget

Architectural study · 16 December 2026

**A caller willing to wait 500 ms may need the last required answer by 400 ms.** Work backwards from when the caller must receive the result, and give every service that can change durable state a way to resolve its decision after the wait ends.

## Why a local timeout is insufficient

An intermediary can spend most of a request’s lifetime in a queue before starting a fresh timer. Even a dependency that respects the original deadline can return too late for its parent to validate the answer, commit a change and send confirmation. A timeout limits the duration of a wait. A deadline fixes when that wait ends. A reserve moves a child’s cutoff earlier to protect the work that follows.

There is also a cost to other callers. Michael T. Nygard distinguishes a delay establishing a connection from a delay waiting for a reply. Either can occupy a worker that a quick refusal would free. [*Release It!*, 2nd ed. (2018), ch. 4, “Stability Antipatterns,” publisher’s excerpt, “Integration Points,” pp. 11–12](https://media.pragprog.com/titles/mnee2/antipatterns.pdf#page=11).

Two queueing results explain how that cost grows.

* **How much work remains in flight?** [John Little (1961)](https://bpb-us-e1.wpmucdn.com/sites.mit.edu/dist/9/2055/files/2020/05/ContentServer.pdf) relates mean occupancy to arrival rate times mean residence time in steady state. At 1,000 calls/s, increasing mean residence from 20 to 200 ms raises average occupancy from 20 to 200 calls, assuming both regimes are stable. Apply the relation separately at each boundary. A caller can release its slot while the recipient still holds one.
* **How quickly can queueing consume the budget?** In a stable, single-server, first-come-first-served queue with Poisson arrivals and independent service times of fixed distribution and finite second moment, mean queue wait scales with **ρ / (1 − ρ)** as utilization **ρ** rises. Moving from 85% to 95% multiplies the mean wait by **3.35**. Greater service-time variance at the same mean makes it worse. This deduction uses the Pollaczek–Khinchine formula in [Richard Larson and Amedeo Odoni, *Urban Operations Research*, MIT online edition of the 1981 text, ch. 4, §4.7](https://web.mit.edu/course/other/urban_or_book/OldFiles/www/book/chapter4/4.7.html). The ratio describes a mean under those assumptions. It cannot predict a production p99.

[Mike Ulrich, *Site Reliability Engineering*, 1st ed. (2016), ch. 22, “Latency and Deadlines”](https://sre.google/sre-book/addressing-cascading-failures/#xref_cascading-failure_latency-and-deadlines) recommends carrying the deadline down the call tree, checking it at each stage and leaving time for transit and parent processing. The model below extends that reasoning to two independent owners of durable state.

## Working backwards from the deadline

**Hypothetical booking.** All arrows, policies and times in both diagrams are assumptions of this study. A customer wants confirmation within 500 ms of dispatch. The gateway queues and forwards requests. Booking owns the operation and its final outcome. It needs a valid fare and a seat allocation. Seats owns allocations and holds a seat until Booking explicitly releases it. A venue description improves the response but cannot affect its validity.

Measure the deadline **D** and current time **t** from dispatch. The remaining budget is **D − t**. A parent needing **S** milliseconds after a child replies may wait for that round trip for at most **min(local cap, D − t − S)**. If the result is zero or negative, skip the call. Each child applies the rule again to its inherited cutoff, including its own return trip. Siblings can use the same interval. Sequential stages consume it in turn.

Booking allows 15 ms for the return through the gateway, 75 ms to commit and receive acknowledgement, and 10 ms to combine and validate the inputs. It therefore needs acknowledgement by **485 ms**, must submit the write by **410 ms**, and must receive both required answers by **400 ms**. A read-only preview that checks availability and skips the final write could wait until **475 ms** for its inputs.

### Normal operation

```mermaid
sequenceDiagram
    participant C as Caller
    participant G as Gateway
    participant B as Booking
    participant D as Booking store
    participant F as Fares
    participant S as Seats
    participant V as Venue
    C->>G: Request, key, deadline
    G->>B: 470 ms left on arrival
    B->>D: Claim key and record intent
    D-->>B: Pending, this attempt owns dispatch
    Note over B,V: At 60 ms start all three calls together
    B->>F: Read fare
    B->>S: Allocate once for this key
    B->>V: Optional description
    V-->>B: Text at 155
    F-->>B: Fare at 185
    S-->>B: Allocation at 210
    B->>D: Save booking and result at 220
    D-->>B: Committed at 265
    B-->>G: Confirmation at 270
    G-->>C: Delivered at 280
```

All times below are milliseconds. The middle column always shows what the **caller** has left. The service making a decision may have considerably less.

| Elapsed | Caller has left | Decision |
| ---: | ---: | --- |
| 0 | 500 | Caller assigns a stable operation key and starts waiting. |
| 10 → 25 | 490 → 475 | Gateway queues for 15, allows 5 for forwarding and passes 470. |
| 30 → 45 | 470 → 455 | Booking counts 10 in its queue and 5 for authorization and admission. The 455 remaining cover 15 for intent, an 80 minimum for calls and 100 for finalization. |
| 45 → 60 | 455 → 440 | Booking spends 15 durably recording the intent before any external mutation. A matching existing operation takes the status path. |
| 60 | 440 | Both required round trips have 340. With 5 each way, each recipient gets 330 at arrival, expiring at 395. Venue gets 110 inside a 120 round-trip cap. |
| 85 | 415 | After 5 in transit and 20 queued, Seats has 310 until 395. Its policy requires at least 40 for storage and 20 for local response work. It proceeds. |
| 155 | 345 | Accept the description. At 180, or earlier if both required answers arrive, drop any outstanding description. |
| 185 | 315 | Fare arrives. Booking can wait another 215 for Seats. |
| 195 → 210 | 305 → 290 | Seats commits the allocation, spends 10 formatting and 5 returning it. Booking joins immediately. |
| 220 | 280 | Validation passed. The 280 remaining exceed the 90 required for commit and return. Booking submits its final write. |
| 265 → 280 | 235 → 220 | Acknowledgement arrives after 45. The caller receives the result 15 later. |

**Critical path.** Add durations along each required dependency path and take the longest, as in [Jalaparti et al., §3, equation 1](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/02/kwiken_sigcomm13.pdf#page=5). Here ingress, admission and intent take 60, the fare and seat round trips take 125 and 150 in parallel, and the remaining stages take 10, 45 and 15. The total is **60 + max(125, 150) + 10 + 45 + 15 = 280 ms**. Seats determines the join. A slower fare can take its place. Venue can still compete for shared capacity even though the join never waits solely for it.

| Policy at the 60 ms fork | Latest answer Booking waits for | Projected finish if the remaining stages take 100 ms |
| --- | ---: | ---: |
| Fresh 400 ms timeout on each call | 460 ms | 560 ms |
| Propagate only the caller’s deadline | 500 ms | 600 ms |
| Propagate the cutoff after withholding the reserve | 400 ms | 500 ms |

The first two projections assume processing continues after the caller leaves. Reserves protect time on the schedule. They cannot guarantee capacity or delivery. A strict cutoff also loses some possible successes. An answer at 410 ms followed by the normal path’s 70 ms would finish at 480 ms.

**Which calls should start?** In this model Booking skips Venue when less than 160 ms remain before the join, and declines to start the required round trips with less than 80 ms. These are illustrative admission policies. Only a genuine lower bound proves a path infeasible. A service that usually takes 150 ms on a cache miss might still answer a hit in 2 ms. Recheck after each queue, before each attempt and before each write. If Booking has already recorded intent, it must resolve that record even when it skips every call.

## Two timeouts with different durable outcomes

### Seats commits after Booking stops waiting

Now the gateway queues for 150 ms and Booking for 85 ms. Together with 15 ms of transit, 5 of admission and 15 of intent recording, they move the fork to **270 ms**. The caller has **230 ms** left. Booking has **130 ms** for the join, enough under its policy for Fares and Seats. It sends nothing to Venue.

```mermaid
sequenceDiagram
    participant C as Caller
    participant B as Booking
    participant S as Seats
    participant R as Booking recovery
    Note over C,R: Gateway and fare read omitted. Times in ms.
    B->>S: Allocate at 270, allow 120 on arrival
    S->>S: At 305 submit the write
    Note over B,S: Fare ready at 365. Seats cutoff expires at 395.
    B-->>S: At 400 request cancellation
    B-->>C: Outcome unresolved, delivered at 415
    S->>S: Allocation commits at 470
    Note over B,R: Pending intent survives even if the caller leaves
    R->>B: Try to move pending to release required
    B-->>R: Transition won, booking excluded
    R->>S: Close this key and release its allocation
    S-->>R: Closed, late requests rejected
    R->>B: Record terminal failure
```

Seats receives the request at 275 and queues it for 30. At **305** the caller has **195** left and Seats has **90** until its own cutoff. The 60 ms admission check passes. Storage then stalls for 165 ms. At **395** the caller still has **105** left, but Seats cannot interrupt this write. At **400**, Booking has its reserved **100** left and lacks an allocation result. It skips its final booking write. The cancellation reaches Seats at **405**. The caller receives an unresolved outcome with **85** left. The seat is allocated at **470**, 70 ms after Booking stopped waiting and 30 ms before the caller’s original deadline.

### Booking itself commits after the caller leaves

Change just the late branch. Seats replies at **395**, leaving **105**. After validation, Booking submits its write at **405** with **95** left. A 120 ms storage stall outlasts the acknowledgement cutoff at **485**. The status reply is lost. At **500** the caller gives up. At **525** the booking commits. Releasing the seat merely because the caller timed out would now invalidate a successful booking.

### Who resolves the result?

A lost request, a paused process and a committed write with a lost reply can look identical to the caller. [Dwork, Lynch and Stockmeyer (1988), p. 288](https://groups.csail.mit.edu/tds/papers/Lynch/jacm88.pdf) describe models where bounds are unknown or hold only after an unknown time. The implication for a single call is that silence by a chosen deadline cannot identify its history. [Martin Kleppmann’s Cambridge lecture notes (2021/22), §1.3, p. 10](https://www.cl.cam.ac.uk/teaching/2122/ConcDisSys/dist-sys-notes.pdf#page=10) explain the lost-reply ambiguity directly.

**Recovery rule for this model.** Booking owns recovery even if the caller never returns. It binds the key to the authorized caller and original intent, rejects conflicting reuse and records pending work before dispatch. A recovery worker revisits abandoned operations under its own bounded attempts. The original handler and recovery worker must compete for one durable decision.

If the initial intent acknowledgement is lost, the handler withholds the seat request. If the **fare** fails after both calls start, the handler can cancel Seats but must still account for a possible allocation. The safe response depends on every mutation already dispatched, even when the branch that failed was read-only.

| Evidence | Booking’s permitted action |
| --- | --- |
| No external call sent and no other attempt can send it | Close the intent as declined. Before any intent exists, admission can simply refuse the new request. |
| Pending, including an unanswered write | Resolve against the authoritative store. A missing or stale read is insufficient. While the decision is inaccessible, keep the outcome unresolved. |
| Booking wins the transition from pending | Commit the booking and its replayable result atomically. Return that result on an authorized retry without repeating the fare or seat calls. |
| Recovery wins the transition from pending to release required | Exclude any late booking commit. Ask Seats to release this operation’s allocation and reject later allocation attempts for that key. Mark failure final only after Seats confirms closure. |

The last row must also work if release arrives **before** allocation. Seats serializes the two commands for the same key and retains the closed decision. A reply of “no seat found” without protection against a delayed allocation would leak a seat. If the release reply is lost, recovery can repeat the same release. Retain the evidence through the accepted retry and late-arrival window and reject stale commands beyond it.

This protocol is a design deduction. [Pat Helland, *Life beyond Distributed Transactions* (2007), pp. 139–140](https://www.cidrdb.org/cidr2007/papers/cidr07p15.pdf#page=9) describes the uncertainty of inventory reserved for another entity. [Collin Lee et al., §§2–3](https://web.stanford.edu/~ouster/cgi-bin/papers/rifl.pdf#page=3) explain why a durable completion record must follow the effect across failover. [Malcolm Featonby at Amazon](https://d1.awsstatic.com/builderslibrary/pdfs/making-retries-safe-with-idempotent-apis-malcolm-featonby.pdf#page=4) discusses caller intent and late retries. Replay helps a returning client. The pending record also covers a client that disappears.

## Where time and cancellation travel

**Clock assumptions.** The diagrams use one elapsed timeline. Hosts measure local intervals with monotonic clocks whose origins cannot be compared across machines. Wall clocks can step. [Kleppmann, §3.2, pp. 29–32](https://www.cl.cam.ac.uk/teaching/2122/ConcDisSys/dist-sys-notes.pdf#page=29).

* An **absolute cutoff** accounts for transit and buffering if clocks agree. A receiver 8 ms behind would otherwise wait 8 ms too long. A fast clock can discard viable work. Subtracting a known error bound protects against overrun at the cost of earlier exits.
* A **remaining duration** avoids comparing clocks. Deduct elapsed work at each send and count queue time from receipt. In the slow example, Booking allows 5 ms each way and sends 120 ms for Seats. If the outward trip plus unseen buffering takes 13 ms, Seats starts its timer at 283 and believes it can work until 403. Booking still needs the answer by 400. Hidden delays can accumulate across hops.

**Reported practice.** [Tina Chen at Reddit](https://www.reddit.com/r/RedditEng/comments/pwiemc/deadline_budget_propagation_for_baseplatepy/) reports updating remaining time at each hop and explicitly identifies uncounted transit. [David Yanacek at Amazon](https://aws.amazon.com/builders-library/using-load-shedding-to-avoid-overload/) describes requests already expired in receive buffers before the server starts measuring. Neither account supplies a bound for the example. Even an accurate timer cannot prevent a pause between a successful check and a write. If the business forbids a late effect, its owner must enforce expiry at the decision itself with a trustworthy time reference.

**Cancellation.** A gateway can relay a disconnect. A queue can discard an expired entry. A worker can check before an expensive stage and cancel its own children. An explicit signal can arrive before the inherited deadline, for example when a required sibling fails. A local timer can still fire if the signal is lost. Neither forces an uncooperative worker to stop or proves that storage rolled back. [Ulrich on cancellation](https://sre.google/sre-book/addressing-cascading-failures/#cancellation-propagation-1) and the [gRPC cancellation guide](https://grpc.io/docs/guides/cancellation/) describe these separate responsibilities.

Suppose Venue starts a non-interruptible read. Booking loses interest at 180 ms but the worker holds its slot until 320 ms. Those 140 ms are wasted if only this caller can use the result. A shared cache refill may still benefit other callers. Give such work a separate owner, capacity limit and expiry.

**Controlled evidence.** [Lexiang Huang et al., *Metastable Failures in the Wild* (2022), §5.3, figure 6](https://www.usenix.org/system/files/osdi22-huang-lexiang.pdf#page=13) removed hot cache entries in an experimental application. When backend reads timed out, the cache could not refill and repeated misses sustained overload. Raising the timeout from one to two seconds increased the disturbance needed to prevent recovery within their observation window. That experiment explains why indiscriminate cancellation can prolong overload. It supplies no general two-second rule.

## How likely is a timely answer?

**Deductions.** Let *Fᵢ(b)* be the probability that branch *i* returns a usable answer within *b* milliseconds. Increasing a clock margin by 8 ms on a 130 ms allowance costs *Fᵢ(130) − Fᵢ(122)* in branch success probability if the workload stays fixed. Where the distribution rises sharply, a small margin can discard many requests.

For a fixed interval, an all-required join succeeds only when every required branch succeeds. Under independence, multiply their probabilities. At 99.9% each, 100 independent calls yield **0.999¹⁰⁰ ≈ 90.48%** successful joins. A 99% join target would require about **99.990% per call** if all are alike.

Perfectly synchronized misses with those same marginal rates give 99.9% successful joins, yet every branch fails together on the bad requests. A duplicate on the same bottleneck offers little relief. Pairwise correlation alone cannot specify the probability that all branches finish. Shared congestion can also slow the subsequent commit. A reserve based on typical commits may be least adequate just when the reads use all their time.

### Retries spend time and capacity

At 370 ms only 30 ms remain before the join, even though the caller has 130 ms. A 12 ms backoff and an attempt needing at least 25 ms cannot fit. Recompute after the delay, include transport attempts and repeat only safe operations.

[Michael Cartmell at Grab, figure 1.3](https://engineering.grab.com/context-deadlines-and-how-to-set-them) illustrates a 600 ms p99 followed by a 50 ms median retry. His 0.5% residual timeout estimate is **1% × 50%**. The second factor must be the chance of missing 50 ms *given that the first attempt missed 600 ms*. A marginal median alone cannot establish that. If congestion raises the conditional miss probability to 90%, the residual becomes 0.9%, even with no other overhead.

Five nested layers making up to three **total attempts** each can drive **3⁵ = 243** calls to the last dependency if time permits. Randomizing backoff spreads demand but adds no capacity. [Marc Brooker, *Timeouts, retries, and backoff with jitter*](https://d1.awsstatic.com/builderslibrary/pdfs/timeouts-retries-and-backoff-with-jitter.pdf#page=3) favors a single retry owner for low-cost operations and sizes a local timeout from an acceptable false-timeout rate. He reports failures after deployments because new connections exceeded a roughly 20 ms limit that worked on reused ones. Ulrich’s parent deadline can still force an earlier stop.

[Alejandro Forero Cuervo, *Site Reliability Engineering*, 1st ed. (2016), ch. 21, “Handling Overload”](https://sre.google/sre-book/handling-overload/) describes limiting both attempts per request and the fraction of a client’s traffic spent retrying. The former bounds one request’s amplification. The latter protects other callers when many requests fail together.

**Incident.** In [Amazon’s SimpleDB disruption](https://aws.amazon.com/message/65649/), a burst of deregistrations slowed the lock service. Healthy storage and metadata nodes timed out repeatedly and withdrew from the cluster. Storage nodes then needed the unavailable metadata nodes to authorize reentry. Operators lengthened the handshake timeout and restarted some metadata nodes. This was a membership decision, far more consequential than dropping a venue description. The report shows how a short timeout can amplify failure without giving a latency distribution from which to choose a new limit.

## What production graphs show

### Google measured the cost of waiting for everyone

**Observation.** A root sent work through intermediate servers to many leaves. [Jeffrey Dean and Luiz André Barroso, *The Tail at Scale* (2013), pp. 76–77, table 1](https://cs.brown.edu/courses/csci2950-u/s18/papers/p74-dean.pdf#page=3) measured these completion times at the root.

| Completion event | Median | p95 | p99 |
| --- | ---: | ---: | ---: |
| One random leaf | 1 ms | 5 ms | 10 ms |
| 95% of leaves | 12 ms | 32 ms | 70 ms |
| All leaves | 40 ms | 87 ms | 140 ms |

**Transfer.** The slow booking’s 130 ms allowance lies between p95 and p99 for collecting everything, yet above p99 for collecting 95%. This comparison illustrates how the join rule changes the tail. It cannot predict booking latency. A count of successful replies cannot substitute for a particular seat allocation. The table establishes neither a propagated cutoff nor a final write.

**When to duplicate work.** In a [separate read benchmark, p. 77](https://cs.brown.edu/courses/csci2950-u/s18/papers/p74-dean.pdf#page=4), sending a duplicate after 10 ms while the first request was outstanding reduced p99.9 for fetching 1,000 keys across 100 servers from 1,800 to 74 ms with 2% more requests. Dean and Barroso recommend hedging when another replica can escape local delay, then cancelling outstanding copies. [Brooker warns against retries under overload](https://d1.awsstatic.com/builderslibrary/pdfs/timeouts-retries-and-backoff-with-jitter.pdf#page=4). The recommendations diverge because spare capacity and the cause of delay differ. A duplicate that joins the same saturated queue can delay both attempts.

### Bing and Uber found different critical paths in the tail

**Bing.** Spelling preceded parallel web, image and video searches. Web search itself divided index lookup across workers, combined results by rack and tier and generated snippets. Over 30 days in December 2012, across 64 workflows, roughly 10% of stages had a p99 around ten times their own median. For one large workflow, about 90% of stage pairs had Pearson correlation below 0.1, while 9% exceeded 0.5. [Virajith Jalaparti et al. (2013), §§2.1–2.2](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/02/kwiken_sigcomm13.pdf#page=2).

Among the **slowest 5% of web searches**, the scheduler timed out document lookup in 18.7% and network transfer in 20.3%. These subsets can overlap. [Section 2.3, figure 7](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/02/kwiken_sigcomm13.pdf#page=4). The paper’s [evaluation of reissue policies, §5](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/02/kwiken_sigcomm13.pdf#page=9) used trace-driven simulation for 45 workflows with independent sampling. Its reported gains belong to that simulation.

**Uber.** A driver task endpoint assembled a plan by calling other services. A task completion lookup absent from the median critical paths accounted for 47% of execution in the p95 comparison. The percentage describes time in those selected traces. [Zhizhou Zhang et al., *CRISP* (2022), figure 12](https://www.usenix.org/system/files/atc22-zhang-zhizhou.pdf#page=10).

**Transfer.** Trace whole requests, including nested calls and transit. A diagram drawn from a typical request can omit the very operation that determines whether a deadline is met. Weak linear correlation across most stages cannot establish independence in the tail.

### Shared queues change what a deadline can achieve

**Search clusters.** [Mohammad Alizadeh et al., §§2.1–2.3](https://www.microsoft.com/en-us/research/wp-content/uploads/2010/01/dctcp-public.pdf#page=2) describe backends typically allowed 230–300 ms after network and rendering allowances, with worker deadlines around 10–100 ms. Aggregation could continue with less complete results. A top-level aggregator sent work to intermediate aggregators, each querying 43 peers in its rack. Simultaneous replies competed for one output queue.

In one episode all but one reply came back over 12.4 ms. A loss delayed retransmission by 300 ms, typically too late to count. In [one production application, figure 8](https://www.microsoft.com/en-us/research/wp-content/uploads/2010/01/dctcp-public.pdf#page=5), switching off a 10 ms window for staggering sends cut p95 and lower percentiles by a factor of ten while p99.9 doubled. Spending some budget to spread sends can improve the extreme tail while hurting the median.

**WeChat.** [Hao Zhou et al., *Overload Control for Scaling WeChat Microservices*, §§4.1–4.2](https://arxiv.org/pdf/1806.04075#page=5) describe a 20 ms average queue-wait threshold alongside a 500 ms default task timeout. Servers returned admission thresholds to upstream callers, which could skip requests likely to be rejected. In the [in-house stress test, §5, figure 6](https://arxiv.org/pdf/1806.04075#page=10), a response-time rule started shedding at 630 requests/s, a queue-time rule at 750. These are test-cluster rates. The production design propagates admission information. The paper does not establish a per-request commit reserve.

**Transfer.** Local queue wait helps identify where demand exceeds capacity. Remaining time tells a caller whether this particular operation is still worth starting. A healthy server can receive an expired request, and an overloaded server can receive a fresh one.

## Conditions and limits

* **Correctness** depends on the validity of required facts at commit, exclusive ownership of each decision, durable replay and safe release. An optional omission must preserve the business contract. If a separate service cannot report or safely reverse an uncertain effect, the workflow needs an explicit unresolved state and a recovery owner.
* **Progress** needs capacity for admitted work and recovery, bounded queues and retries, advancing timers and eventual access to the decision records. A partition can keep an outcome unresolved indefinitely. If automatic recovery exhausts its attempts, retain the evidence and escalate to the owning service’s operators.
* **A simpler design** suits a single read with one bounded wait covering setup through reply. A shallow read tree with negligible work after the join may need only an inherited deadline. A single local write after read-only calls can couple the effect and replay record without managing a remote reservation. If the consumer can use an acceptance receipt, persist the command and give completion its own lifecycle.

**Unresolved for a new workload.** None of the cited systems measures the joint distribution of booking queues, seat allocation, final acknowledgement and caller receipt. Size the reserve from the interval between the last required answer and caller receipt, grouped by load and traffic class. Check whether slow reads predict slow commits. Track useful results delivered on time per second alongside refusals, omitted results, timeouts, work after cancellation and late commits. A latency chart restricted to successful replies hides the cases that matter most.
