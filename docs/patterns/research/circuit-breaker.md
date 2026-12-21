# Circuit breaker

Architectural study · 16 December 2026 · [Pattern catalog](../README.md)

**Decide whether to send a call after the caller knows which dependency it needs, before the attempt takes a scarce slot.** Share failure history only where it predicts the next attempt’s prospects, and reserve capacity for unrelated work during the time it takes to detect a fault.

A circuit breaker remembers outcomes and can refuse a later attempt locally, even when resources are free. Its value depends on how long failures persist, how expensive another attempt would be and what the caller can still do without it. The hard case is a peer that retains some useful capacity.

## Which requests should still work?

Suppose a buyer submits an order draft and loses the reply. A matching retry can recover a saved draft without a fresh price. A new draft on the same route needs a current quote from Catalog. Shipment tracking uses Carrier. Both peers share the caller’s finite outbound capacity.

The replay rule comes from the [Orders workflow](../../../examples/messaging/orders/README.md). Carrier, the common pool, the controllers and all interactions below are hypothetical. The diagram shows one caller replica. Each gate owns its recent observations, state and trial allowance. Orders owns the decision to return a saved result, omit optional data or fail the operation.

```text
                         Orders
         ┌───────────────────────────────────────────┐
Buyer ──►│ Authorize, validate and select operation  │
         │    │                                      │
         │    ├─ Draft ─► local lookup ─► match ─────┼──► original result
         │    │               │                      │
         │    │              miss                    │
         │    │               ▼                      │
         │    │        Quote breaker ─── permit ──┐  │
         │    │                                   ▼  │
         │    │                            Shared    ├──► Catalog
         │    │                            outbound  │
         │    │                            slots     ├──► Carrier
         │    │                                   ▲  │
         │    └─ Track ─► Tracking breaker ───────┘  │
         └───────────────────────────────────────────┘

Either breaker ── refusal ──► Orders chooses the user-visible outcome
Orders observes each dispatched call ── outcome and duration ──► its breaker
```

Two distinct mistakes can take tracking offline. A single breaker at the entrance can reject work that never needed Catalog. Separate breakers can still let slow quotes consume every slot before the first failure becomes visible.

### From one slow quote to recovery

1. **Closed.** On a miss, the quote breaker admits an attempt. Orders obtains a slot, calls Catalog and reports the outcome to that breaker. After checking the quote, Orders saves the draft and replay result together. An authorized retry with matching identity and input returns the snapshot. Conflicting input fails locally. Neither supplies a Catalog sample.
2. **Slow successes.** Catalog stalls on part of its data. Quick replies dominate the first observations because slow calls are still outstanding. Even if every call eventually succeeds, tracking can expire waiting for a slot. Counting that expiry against Carrier would close off a healthy path.
3. **Open.** Quotes start exceeding their call budget. Once enough recent attempts have completed and the fraction of failures crosses a threshold, Orders stops sending ordinary quote requests. A new draft fails as temporarily unavailable. The buyer can still recover a committed result. Opening the circuit does nothing to reclaim slots held by earlier calls.
4. **Half-open.** After a pause, a limited number of real quotes may proceed as trials. Excess quotes still fail fast. A failed trial reopens the circuit. The timer gives permission to ask again. Only the outcome supplies evidence of repair.
5. **Partial repair.** A cold Catalog can handle occasional quotes. If a common outage started every caller’s timer together, even one simultaneous trial per replica can exceed spare capacity. If the trials succeed and each caller restores full traffic, the next wave can cause a second collapse.
6. **Restored capacity.** In this model callers spread trials over time and raise admission gradually while watching latency, outstanding work and failures. A relapse cuts admission again. Sustained success under representative demand returns the circuit to closed. A probe that only touches a warm cache key cannot establish this.

The staged return is a design choice here. [Martin Fowler’s *Circuit Breaker* (2014)](https://martinfowler.com/bliki/CircuitBreaker.html) illustrates closing after a successful trial. [Damian Polan at Shopify (2020)](https://shopify.engineering/circuit-breaker-misconfigured) models the worker time spent on repeated trials and the risk of closing on a lucky success. Scattering trials reduces coincidence but cannot enforce a fleet-wide limit.

## Why the first failure can arrive too late

For a stable stream, [Little’s law](https://doi.org/10.1287/opre.9.3.383) relates mean occupancy to throughput times mean holding time. At 100 quotes per second and 20 milliseconds per slot, the caller needs two slots on average. Suppose just 5% take six seconds and still succeed. Those five calls per second alone need 30 slots, plus 1.9 for the other 95. A pool of 30 cannot sustain that demand. These are illustrative steady-state requirements. The [original proof by John D. C. Little (1961)](https://fisherp.scripts.mit.edu/wordpress/wp-content/uploads/2015/11/ContentServer.pdf) states the assumptions behind the averages.

A timeout bounds one wait. A concurrency limit bounds present occupancy. A breaker reduces future arrivals using the history of earlier attempts. [Reserve a share of the slots for Carrier](bulkhead.md#how-much-capacity-can-be-lent) and tracking can proceed before a single quote times out, provided Orders also has capacity to accept requests and perform local lookups. A common network outage can still make both peers unreachable.

[David Yanacek’s account of AWS Lambda (2022)](https://builder.aws.com/content/3EuxuD6bWtQ6gEp9FaKQfd3Z2AM/using-dependency-isolation-to-contain-concurrency-overload) describes this distinction in a deployed system. The worker manager can reuse an idle execution environment or ask another service to place a new one. It limits how many threads can wait for placement so that reuse can continue. Yanacek includes this under circuit breaking. The deciding signal here is current occupancy. It works before the manager has a history of placement failures.

## Which calls should share history?

| Boundary | When observations transfer | What gets lost |
| --- | --- | --- |
| Incoming route | Every request needs the same capability. | On the draft route, rejecting at entry loses local replays. Counting replays as successes hides quote failures. |
| Remote operation | One capability fails across replicas. | A single operation may still touch different partitions or support different priorities. |
| Logical peer | Several operations fail together. Pooling detects the common fault sooner. | Frequent cheap reads can hide broken writes. Broken writes can disable healthy reads. |
| Destination instance | The caller can identify and avoid a faulty replica. | A balancer may hide instances. Finer groups get fewer samples, and redirected load can exhaust survivors. |

For Orders, start with **peer and remote operation**. Suppose one of four equally used Catalog replicas fails every call. A peer-wide cutoff above the resulting quarter of failures leaves the problem untouched. A cutoff below it sacrifices the other three quarters. If the routing layer can avoid the bad instance, the remaining three must each absorb a third more traffic to maintain throughput.

[Marc Brooker (2022)](https://brooker.co.za/blog/2022/02/16/circuit-breakers.html) challenges the assumption behind a single cutoff. A client often cannot tell which internal shard will serve the next request. Copying that mapping into every client makes repartitioning costly. Where a stable business distinction predicts the fault, a narrower decision is possible. [Bart de Water (2022)](https://shopify.engineering/building-resilient-payment-systems) describes how Shopify Payments separates card circuits by merchant country because one gateway can use different local acquirers. He gives the design rationale without reporting a measured improvement.

**State ownership is a separate choice.** Two caller replicas can legitimately disagree about the same destination. A shared intermediary can pool sparse observations but can spread one caller’s misclassification. A server sees aggregate demand after clients have paid to reach it. Montesi and Weber model these placements in [*Circuit Breakers, Discovery, and API Gateways in Microservices* (2016), figures 2–4](https://arxiv.org/pdf/1609.05830#page=3). Sharing a single open or closed decision also couples recovery across callers and introduces a dependency on state distribution.

Ownership can make a finer decision practical. In [Meta’s FOQS design (2021), “Enqueue”](https://engineering.fb.com/2021/02/22/production-engineering/foqs-scaling-a-distributed-priority-queue/), one host owns each shard. Its enqueue worker stops accepting new work for that shard on excessive query latency or errors. An acknowledgement for an existing item still belongs to the shard encoded in its identity. The ability to place new work elsewhere does not make existing work interchangeable.

## What counts as evidence?

The reference breaker asks how often a recent attempt on this path failed to produce a usable answer in time. Keep demand, dispatched attempts, unfinished calls, trials, refusals and business results distinguishable. A valid “product unavailable” shows that Catalog answered. A successful fallback can conceal a failed call.

The controller changes its own sample. Once open, it receives no ordinary results from newly arriving work. A falling error count can mean that the caller has stopped trying. During recovery, compare successful quotes with demand as well as attempts sent. A caller that admits one request out of a hundred can report perfect trial success while serving only one buyer.

| Interaction | How it changes the decision |
| --- | --- |
| Timeouts and cancellation | Short waits can classify useful calls as failures. Long waits delay detection. The peer may continue working after the caller gives up. [Michael Cartmell at Grab (2019)](https://engineering.grab.com/context-deadlines-and-how-to-set-them) distinguishes the call’s own timeout from an inherited deadline or sibling cancellation. |
| Retries | One timeout followed by success is one failure in two attempts and one successful operation. Counting final outcomes hides work. Counting attempts gives retried requests more weight. [Corey Scott at Grab (2018)](https://engineering.grab.com/designing-resilient-systems-part-2) explains why the order matters. Here each retry needs fresh admission, and local refusal ends retries on that path. |
| Load shedding | A local refusal before dispatch says nothing new about the peer. Remote rejection of background work can be deliberate protection for interactive traffic. Combining both classes can turn selective shedding into a total outage. |
| Low volume | One miss can dominate a small sample. A minimum sample size can prevent a sparse path from ever tripping. A time window forgets rare faults, while a fixed count can preserve stale faults across a long idle period. |
| Biased samples | Suppose half the replicas work. Two independent uniform choices both succeed one time in four. Two trials pinned to the same randomly chosen replica both succeed half the time. Repeated success on one replica supplies less evidence about the fleet. |

**A change in traffic can invalidate an unchanged rule.** [Logan Martel’s Shopify account (2026)](https://shopify.engineering/rust) describes moving the traffic of many workers into one process. A fixed failure count per shard no longer had the same meaning. The team compared observed failures with the number of attempts using a one-sided binomial test and evaluated the new decisions in production before enforcing them. Separate limits governed concurrent work and each shop’s share. Inference for other workloads requires care. Retries and requests pinned to the same replica can violate the independence assumed by a simple binomial model.

## When should callers stop sending work?

Michael Nygard traces failure propagation through tightly coupled components in [*Release It!*, second edition (2018), chapter 4, “Stability Antipatterns”](https://media.pragprog.com/titles/mnee2/antipatterns.pdf#page=6). In the [first edition (2007), chapter 5, “Stability Patterns,” §§5.5–5.6](https://media.pragprog.com/titles/mnee/mnee-patterns.pdf#page=11), he warns that generic errors can let bad input trip a circuit and prefers explicit coordination when the server can ask callers to back off. Both links are to the publisher excerpts inspected here.

* **Stop subsequent calls.** [Fowler’s state machine](https://martinfowler.com/bliki/CircuitBreaker.html) shows how a caller can act independently. A success clears consecutive failures in his example. He also discusses error frequency. Alternating failures and successes never build a run of two failures, although half the calls fail. A quiet period pays when the fault persists and most attempts in the group would waste resources.
* **Reduce the fraction sent.** Alejandro Forero Cuervo describes Google’s adaptive throttling in [*Site Reliability Engineering*, first edition (2016), chapter 21, “Handling Overload”](https://sre.google/sre-book/handling-overload/). Each client compares recent application demand with backend acceptances, separately by criticality. Once demand exceeds a multiple of acceptances, the client rejects a fraction locally. As acceptances catch up, that fraction falls. Continuing traffic can reveal recovery without a distinct half-open transition. He reports stable rates in practice and cautions that sparse clients have little visibility.
* **Limit extra attempts.** [Brooker at Amazon (2019)](https://aws.amazon.com/builders-library/timeouts-retries-and-backoff-with-jitter/) argues that switching all traffic off introduces modes that are hard to test and can delay recovery. A local retry budget preserves useful first attempts during transient failures. It leaves the original problem intact if first attempts alone can exhaust the caller.

These policies answer different questions. Google counts local refusals as offered demand because the client needs to know how much excess traffic it is holding back. Treating the same refusals as new remote failures could keep a discrete breaker open indefinitely. If a silent dependency supplies no acceptance signal, callers still need bounded waits.

## What production failures reveal

### Netflix kept serving viewers while suppressing reads

[Ben Schmaus, “Making the Netflix API More Resilient” (2011)](https://netflixtechblog.com/making-the-netflix-api-more-resilient-a8ec62159c2d) reports that operators bypassed a shared cache containing incomplete objects. The database throttled the extra reads. The API’s database read circuit tripped and a separate local query cache supplied much of the active data. The dashboard showed an **80% error rate for that circuit** and **157 of 200 API instances serving fallbacks**. Overall video views changed little compared with the previous week.

A timeout, a full dependency pool and queue, or a client exception could each trigger a fallback on the current request. All contributed to a rolling error rate. Once it crossed a threshold, later requests skipped the database entirely. Schmaus describes periodic trials followed by full readmission on success. [Ben Christensen’s 2012 account](https://netflixtechblog.com/fault-tolerance-in-a-high-volume-distributed-system-91ab4faae74a) explains the separate per-dependency concurrency limits, waiting bounds and protection for fallbacks.

**What transfers.** Exhaustion of a dedicated pool tells Netflix something about that dependency’s path. The shared pool at Orders cannot identify which peer is at fault. Likewise a cached response could preserve viewing, but a stale quote would violate the draft contract. The report gives neither a timeline of individual recovery trials nor a causal estimate of the breaker’s contribution to video views.

### DoorDash blocked valid work on bad evidence

Christopher Meiklejohn and colleagues report an incident matching Nygard’s warning in [*Method Overloading the Circuit*, SoCC 2022, §7](https://christophermeiklejohn.com/publications/socc2022-preprint.pdf#page=13). A crawler sent malformed requests. An intermediate service converted an input error into a server error. The upstream breaker counted it and disabled the path for other users. The authors describe [service and method scope with hosts hidden behind load balancing in §3.3](https://christophermeiklejohn.com/publications/socc2022-preprint.pdf#page=6). Even precise placement depends on preserving the meaning of errors.

### Recovery traffic can lose access to the failing service

[AWS’s 2015 DynamoDB incident report](https://aws.amazon.com/message/5467D2/) describes simultaneous metadata renewals after a network disruption. Timeouts and retries overloaded the metadata service. Previously unaffected servers then missed renewals too. Even the administrative calls needed to add capacity failed. Operators paused metadata requests, reducing retries enough to add capacity. The report describes operator intervention and makes no claim that an automatic breaker caused the outage.

The distinction between the trigger and what keeps an outage going matters for recovery. [Bronson and colleagues, HotOS 2021](https://sigops.org/s/conferences/hotos/2021/papers/hotos21-s11-bronson.pdf#page=4), discuss the difficulty of coordinating local decisions. [Huang and colleagues, OSDI 2022](https://www.usenix.org/system/files/osdi22-huang-lexiang.pdf#page=7), distinguish amplification of work from degradation of capacity. Either can sustain failure after the trigger disappears. Mike Ulrich describes the role of queues and cold caches in [*Site Reliability Engineering*, first edition (2016), chapter 22](https://sre.google/sre-book/addressing-cascading-failures/).

For Orders, a second path that retries every refused quote could sustain the overload. Give repair operations independent access and bounded capacity. Keep process liveness, diagnostics and the means to reverse an operator override reachable. A successful probe while traffic is absent proves very little about the load a recovering service can sustain.

## What would demonstrate isolation?

**Correctness** requires authorization before revealing a saved result, a matching [request identity](../../../internal/platform/idempotency/README.md), a valid freshness policy and one classification per attempt. A late reply from before the trip cannot qualify as a recovery trial. If Orders loses confirmation of a write, it must resolve the outcome using the same identity. The Catalog breaker cannot settle that question.

**Progress** requires a chance to learn again. Bound concurrent trials and their duration so a hung trial cannot hold admission forever. Eligible traffic must eventually arrive, or an independent safe probe must exercise the impaired capability. Returning demand, including other clients, retries and fallbacks, must fit the capacity available as the peer warms up.

In [Netflix’s production experiments (2017), “Concentration”](https://netflixtechblog.com/chap-chaos-automation-platform-53e6d528371f), Ali Basiri and colleagues found that spreading injected failures across the fleet left enough spare capacity that breakers did not trip. They isolated experimental and control clusters to expose a few callers to a high failure fraction. For the hypothetical Orders system, apply that lesson by observing one controller and its actual traffic alongside fleet totals.

| Intervention | Evidence to look for |
| --- | --- |
| Slow quotes without errors, then stop Catalog | Tracking still reaches Carrier. Local work retains capacity. Once open, ordinary quote dispatch stops and no new draft uses an unverified price. |
| Replay an authorized draft, then vary identity or input | The matching request returns the saved snapshot without a Catalog call or second write. Unauthorized or conflicting requests cannot recover it. |
| Restore one replica, then full capacity under demand | Measure aggregate trial load across callers against spare capacity. A failed trial restores protection. Healthy partitions remain usable and a fresh draft eventually succeeds with a current quote. |

**Repository boundary.** The [local profile](../../decisions/foundation.md#transport-decisions) has no breaker. The [Quotes and Rates contract test](../../../tests/contract/foundation_test.go) checks local success during a peer outage and paid lookups after restart. [Readiness covers the full API](../../decisions/foundation.md#signals-and-recovery). A router removing every unready caller could make even the local operation unreachable. Direct calls alone cannot establish routed availability. The [earlier synthetic route experiment](../../decisions/evidence.md#http-and-replay) motivates the replay check, which remains part of the [planned verification matrix](../../../tests/README.md#minimum-failure-matrix).

**When to keep it simpler.** Prefer bounded waits and isolated capacity when slow calls are the main risk or history has little predictive value. Limit retries if extra attempts cause the overload. Where the server knows which work it can still accept, use that information to shed selectively. A breaker earns its place when refusing a likely failure saves more useful work than it blocks and the caller can detect recovery safely.
