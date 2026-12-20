# Retry with backoff

Architectural study · 16 December 2026 · [Pattern catalog](../README.md)

**A retry helps when repeating the operation is safe and another attempt can reach available capacity in time. It prolongs an outage when the extra work keeps the queue long enough for the next group of callers to time out, even after the original fault clears.**

Both can happen at once. A caller recovers a lost reply while its extra request delays several others. Judge recovery by **timely goodput**, the number of distinct operations per second that deliver a useful result before their deadline. Track the eventual outcome of accepted writes separately.

## One reservation, three retry decisions

A transient loss is expensive to expose to every customer. A second attempt can reach a different worker, outlast a brief stall or recover an answer that never made it back. The difficulty is that each caller sees only its own wait. The same silence can mean that the first attempt never arrived, is still queued, is executing or has already committed.

The following reference design is hypothetical. All components, messages and state assignments are assumptions. The first path shows independent retries. The last exchange shows an alternative for resolving an uncertain result.

```text
  Client fleet         Gateway            Orders                 Inventory
  intent K             route              pending order K        queue and workers
  final deadline       local timer        local timer            stock and result K
  retry?               retry?             retry?                 admit or reject?
       |                    |                    |                     |
       |-- reserve K ------>|-- forward K ------>|-- hold stock K ---->|
       |                    |                    |                     | commit hold
       |                    |                    |                     | and result K
  Normal reply
       |<-- order state ----|<-- order state ----|<-- result for K ----|
  Lost reply and independent timeouts
       |                    |                    |   X-- result for K -|
       |                    |                    |-- retry K --------->|
       |                    |-- restart K ------>|-- hold stock K ---->|
       |-- restart K ------>|-- forward K ------>|-- hold stock K ---->|
  Alternative after a lost reply
       |                    |                    |-- look up K ------->|
       |                    |                    |<-- known state -----|
       |<-- order state ----|<-- order state ----|                     |
```

**Normal operation.** The client identifies one reservation intent as K. Each hop forwards that identity. Orders records a pending reservation before dispatch. Inventory reserves one unit and records the result for K in the same commit. Orders saves that result before returning success. A later request can read the saved answer locally.

**Partial failure.** Inventory loses workers. Requests spend most of their time waiting. One hold commits, but its reply is lost. Many Orders calls time out together. Orders retries while some original calls still occupy workers. The gateway's timer expires during those waits and restarts the work. Clients do the same to the gateway. If a repeat joins an existing pending operation, that branch of amplification disappears. Here each arrival starts fresh work.

**A misleading rejection.** Inventory regains its workers, but the queue is still full. It rejects the latest attempt before admission. That refusal says nothing about the first hold. Reporting failure and creating another reservation under a new identity could take a second unit. Even if Inventory recognizes every duplicate, receiving, authenticating and looking up the repeats costs capacity. The system can preserve stock correctly while remaining unavailable.

## Retry, reconcile, defer or stop

Andrew Birrell and Bruce Nelson describe a communication exception that leaves the caller unable to tell zero invocations from one in [*Implementing Remote Procedure Calls* (1984), §3.1](https://www.cs.cmu.edu/~15712/papers/birrell84.pdf#page=11). Even perfect duplicate suppression in the network misses retries that the application originates itself, as Jerome Saltzer, David Reed and David Clark explain in [*End-to-End Arguments in System Design* (1984), §3.3](https://groups.csail.mit.edu/ana/Publications/PubPDFs/End-to-End%20Arguments%20in%20System%20Design.pdf#page=7).

The following decisions apply to the **history of all attempts** for K.

| Evidence available to Orders | Decision |
| --- | --- |
| The send failed before transmission or Inventory guarantees pre-execution rejection. No earlier attempt could have taken effect. | **Retry** if the cause is transient, the dependency permits it, time remains and there is a plausible route to spare capacity. An isolated busy worker and an overloaded partition call for different responses. |
| A reply was lost, a deadline expired after dispatch or an earlier attempt may still be running. | **Reconcile** with Inventory under K. Recover a committed result, follow a pending decision or repeat under K while safe replay is guaranteed. Even an authoritative absence now can race a late original. |
| A safe attempt cannot fit the caller's remaining time, but the work still has value. | **Defer** only if a durable owner has accepted the obligation and the caller accepts a pending result. Retain the identity, pace later work against the same dependency and assign responsibility for expired or exhausted work. |
| The intent is invalid, Inventory definitively declined it, capacity is unavailable or the budget is spent. | **Stop** synchronous retries and propagate the reason. Return a known decision if one exists. Preserve unresolved writes for reconciliation. A stop signal cannot turn an unknown outcome into a decline. |

**Correctness.** Inventory must bind K to the caller, operation and meaningful inputs, reject conflicting reuse, serialize concurrent duplicates and retain the result across restarts through the permitted replay horizon. A delayed request outside that window needs independent evidence before replay. A separate external side effect needs equivalent protection at its own authority. [Malcolm Featonby, *Making retries safe with idempotent APIs*](https://aws.amazon.com/builders-library/making-retries-safe-with-idempotent-APIs/).

Duplicate suppression and ordering solve different problems. Suppose a delayed request to set a reservation to two units arrives for the **first** time after the buyer has cancelled. There is no duplicate to detect. If cancellation must win, Inventory must check the expected revision or enforce a terminal state. This is the lost-update problem described in [RFC 9110, §13.1.1](https://www.rfc-editor.org/rfc/rfc9110.html#section-13.1.1).

**Progress.** A useful synchronous retry needs enough time for the wait, a plausible attempt, recording and the return trip. Eventual resolution also requires a reachable authority, a surviving owner of pending work and capacity for that owner to make progress. Bound status queries and deferred work too. A synchronized wave of lookups can consume the capacity needed to finish the original holds.

## How attempts multiply

All calculations through the queue example are hypothetical. Each attempt makes one downstream call with no fan-out. The attempt count includes the initial send.

### Total work and simultaneous work

If the client, gateway and Orders each allow three attempts and restart the entire path below them, one operation can produce 3 gateway calls, 9 Orders calls and **27 Inventory calls**. Multiply the attempt limits along the path. This bounds total calls over an operation's lifetime. Timing determines the peak rate and concurrency.

Under a narrower model, suppose every leaf attempt independently fails with probability *p*. All failures are retryable, calls run serially, intermediate hops never fail and time is unlimited. Reaching attempt *j* requires *j − 1* failures. With a limit of *A* attempts, the expected count is **1 + p + … + pᴬ⁻¹** and the success probability is **1 − pᴬ**.

| Owners with three attempts each | Maximum Inventory calls | Mean at 10% failure | Mean at 90% failure |
| --- | ---: | ---: | ---: |
| Orders | 3 | 1.1100 | 2.71 |
| Gateway and Orders | 9 | 1.1111 | 6.13 |
| Client, gateway and Orders | 27 | 1.1111 | 9.42 |

At 800 operations/s and 10% independent failure, one owner gets 99.9% eventual success for 888 attempts/s. A mild fault test barely distinguishes the policies. During a shared outage, the chance of failing **given the first failure** can approach one. The independent model then loses its predictive value.

**A slow failure can create overlap.** Give the client, gateway and Orders per-attempt timeouts of 800, 500 and 300 ms respectively. Each waits 50 ms before retrying and allows three attempts. Every Inventory call takes 350 ms. Assume enough workers, negligible transit, discarded late replies and no cancellation or joining of duplicates.

Each Inventory start time in milliseconds is **850i + 550j + 350k**, where each index independently takes 0, 1 or 2. A call occupies a worker from its start up to, but excluding, its finish.

| Time from the first send | What the timers cause |
| --- | --- |
| 350 ms | Orders starts its second attempt as the first worker finishes. |
| 550 ms | The gateway starts a second Orders call while the first Orders call is still retrying. |
| 1,400 ms | Four Inventory calls overlap. They started at 1,100, 1,200, 1,250 and 1,400 ms. |
| 2,500 ms | The client gives up after three waits of 800 ms and two pauses. Six more Inventory calls will start and nine will finish after this point. |
| 3,850 ms | The last worker finishes, 1,350 ms after the caller left. |

**A fast failure can exhaust the same allowance inside one deadline.** With 5 ms rejections treated as retryable and 10 ms gaps, all 27 serial attempts fit in 27 × 5 + 26 × 10 = **395 ms**. Propagating an 800 ms end-to-end deadline prevents late starts when every hop honors it. It still permits this burst. Cancellation can reclaim only work that can actually stop and cannot undo a commit.

### What backoff and jitter change

In [Robert Metcalfe and David Boggs, *Ethernet* (1976), §4.4](https://www.cl.cam.ac.uk/teaching/0809/DigiCommI/metcalfe1976ethernet.pdf#page=6), a detected collision doubles the mean random wait. Repeated collisions suggest more contenders on a shared channel. A service timeout is a weaker signal. [Sally Floyd and Van Jacobson (1994), §VII](https://www.cl.cam.ac.uk/teaching/2021/CompNet/files/p122-floyd.pdf#page=13) showed how even initially independent routing timers can synchronize and how randomization disrupts that coupling. Their numerical thresholds apply to routing messages.

Now isolate one owner. A hundred calls start together at time zero. Every attempt times out after 200 ms. Each has a one-second overall deadline. Exponential backoff grows the wait by a fixed factor up to a ceiling. Full jitter draws a fresh, independent uniform wait between zero and that round's upper limit.

| Wait after each failure | Second send | Third send |
| --- | --- | --- |
| None | 200 ms | 400 ms |
| Fixed at 100 ms | 300 ms | 600 ms |
| Exponential, 100 then 200 ms | 300 ms | 700 ms |
| Full jitter over the same two windows | 200–300 ms | 400–700 ms |

Deterministic waits move the whole crowd together. With full jitter, expect ten second sends per 10 ms interval within the window. Individual intervals can be busier. The third send depends on the sum of two random waits, so it clusters more toward the middle. At the same upper limits full jitter also halves the mean wait. If the dependency specifies a minimum delay, spread eligible retries **after** it. Waking everyone at the minimum can recreate the spike.

All four policies still spend 300 calls if every attempt fails. A cap on the wait alone allows retries to continue indefinitely.

### Can the queue drain?

Assume Inventory can now finish 1,000 equal-cost attempts/s and 800 fresh attempts/s keep arriving. Only **two extra attempts per 10 ms** fit on average. Even the jittered second wave above adds ten. Spreading those 100 calls over half a second would consume all spare capacity on average and leave none to drain old work.

Let Q be unfinished work ahead of an arrival in attempt equivalents, F and R the admitted fresh and retry rates, and C the currently usable service rate. In a first-in, first-out fluid approximation with continuing work after timeout, a positive backlog changes by **F + R − C** per second. New work waits roughly **Q / C** seconds before service while capacity holds.

Suppose a partial failure leaves Q = 300. The initial wait is about 300 ms, already longer than the 200 ms timeout. With deterministic backoff, each eligible first attempt in that group generates another arrival 300 ms after its original send. These callers waiting to retry are invisible in Q. Their return can keep the next group's wait above the timeout.

| Admitted retries/s across all callers | Total admitted/s | Backlog change/s | Time to clear 300 at constant rates |
| ---: | ---: | ---: | ---: |
| 0 | 800 | −200 | 1.5 s |
| 100 | 900 | −100 | 3 s |
| 200 | 1,000 | 0 | No drain |
| 800 | 1,600 | +600 | Backlog grows |

With one possible retry per request, fewer than one in four can retry on average while the queue drains. With further attempts, charge all of them against the same margin. Dividing capacity by 27 describes a worst case in which every operation consumes its entire allowance at equal cost. It supplies no universal threshold for collapse.

**Rejection also costs work.** Suppose a refusal consumes 5% of a full attempt on the same scarce processor. Two thousand rejections/s cost 100 attempt equivalents/s. With 800 first attempts and 100 admitted retries per second, that erases the entire drain margin. Count only distinct costs and use separate balances for different resources. A network bottleneck can saturate while database workers sit idle.

If fresh work alone fits but retries keep producing timeouts after capacity returns, the system can remain stuck. [Nathan Bronson et al., *Metastable Failures in Distributed Systems* (HotOS 2021), §2.1](https://sigops.org/s/conferences/hotos/2021/papers/hotos21-s11-bronson.pdf#page=2) distinguish the transient trigger from the feedback sustaining this failure. A finite backlog that drains on its own can also delay recovery, without a self-sustaining loop.

## Who can authorize another attempt?

For the reservation, let Orders decide whether to repeat a hold. It understands K and can ask Inventory what happened. Inventory decides whether to admit the work. The client and gateway can retrieve order status without restarting the hold. Propagate remaining time and cancellation toward Inventory, and carry overload, stop and outcome information back to the caller.

| Policy | What it controls | Failure it leaves open |
| --- | --- | --- |
| Independent decisions at every layer | A local caller can act on evidence such as a failure before transmission. | Each outer attempt resets inner allowances. A generic timeout hides whether an abandoned call is still running. |
| Single owner at Orders | A three-attempt limit bounds hold requests to three per K if repeat arrivals and restarts share the same state. | Every order can spend its allowance at once. One owner per operation gives no bound across operations. |
| Shared retry budget for the constrained partition | All senders together might admit 100 extra calls/s, paced as in the drain example. Keep the per-K limit as well. | A busy tenant can consume the allowance. A capacity drop can erase the margin. Even zero retries cannot fix excess fresh demand. |

Three different mechanisms often go by the name *retry budget*.

* **An operation allowance** travels with K. Count each additional leaf call, including the first call of a restarted inner path. A counter copied into two overlapping branches can be spent twice. A strict bound needs one owner or disjoint allocations, including after a lost reply.
* **A local allowance** limits retries across requests from one client. The [Finagle client guide](https://twitter.github.io/finagle/guide/Clients.html#client-retries) recommends sharing it between automatic and application retries. In [Marc Brooker's 2022 simulation](https://brooker.co.za/blog/2022/02/28/retries.html), dividing fixed traffic among many clients with initially full allowances weakened throttling. Each client saw too few failures to exhaust its allowance. The model supplied random failures independently of load.
* **An aggregate allowance** applies to all senders hitting the same scarce resource. A common admission point can count attempts, or senders can spend disjoint shares. Coordination costs capacity and fixed shares can go unused. Limit bursts and concurrent work too. A server hint can guide local decisions, but delayed feedback alone cannot enforce a fleet limit.

A ratio also needs a denominator. Ten retries per 100 **first attempts** gives 1.10 calls per operation. If retries may be 10% of **all attempts**, the corresponding limit is 1 / 0.9 ≈ 1.11. An allowance replenished by successes behaves differently again during total failure. Existing credits can still fund a burst.

### When experts would retry immediately

In *Site Reliability Engineering* (O’Reilly, first edition, 2016), Alejandro Forero Cuervo describes immediate retries one layer above a rejecting worker in [chapter 21, “Handling Overload”](https://sre.google/sre-book/handling-overload/#handling-overload-errors-AVsjHJ). A large pool makes a different worker likely. Client budgets and backend feedback suppress retries during widespread overload. In [chapter 22, “Addressing Cascading Failures”](https://sre.google/sre-book/addressing-cascading-failures/#retires), Mike Ulrich recommends randomized exponential backoff and bounds per request and across requests. His concern is correlated failure and work continuing past deadlines.

Marc Brooker favors one retry point for inexpensive operations and local limits on retry traffic in [*Timeouts, retries, and backoff with jitter*](https://aws.amazon.com/builders-library/timeouts-retries-and-backoff-with-jitter/). Restarting too high can repeat expensive steps. His five-layer illustration gives 243 calls, counting three total attempts per layer despite the wording “three retries.” Three additional attempts at each layer would give 4⁵ = 1,024.

**Our conclusion.** An isolated, definitive refusal and an alternate healthy worker can justify an immediate second try. A different worker that routes to the same hot partition offers little benefit. If even refusals consume the bottleneck, move admission upstream. [Cuervo describes clients reducing sends based on recent accepts](https://sre.google/sre-book/handling-overload/). [Hao Zhou et al., *Overload Control for Scaling WeChat Microservices* (SoCC 2018), §§4.1–4.3](https://arxiv.org/pdf/1806.04075#page=9) describe servers using queue delay to adjust admission and returning the current admission level to upstream callers. Both approaches can reduce first attempts too. That matters when fresh traffic alone exceeds capacity.

## Why experiments give different answers

**A finite group of writers.** In [Brooker's *Exponential Backoff and Jitter* (2015)](https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/), simultaneous writers compete for one object. One succeeds per round and leaves. Without spreading, N + (N − 1) + … + 1 attempts give quadratic work. With 100 contenders, full jitter more than halved calls compared with deterministic backoff. The store keeps making progress and no new writers replace the winners. Avoiding contention eliminates future attempts.

**Continuing arrivals.** In [*What is Backoff For?* (2022)](https://brooker.co.za/blog/2022/08/11/backoff/), Brooker found that waits barely changed amplification during sustained independent arrivals. In a bounded pool of serial workers, waiting also delayed the next fresh job. [Bianca Schroeder, Adam Wierman and Mor Harchol-Balter, *Open Versus Closed* (NSDI 2006), Fig. 1](https://www.usenix.org/legacy/event/nsdi06/tech/full_papers/schroeder/schroeder.pdf#page=2) explain this distinction. A test that waits for replies before sending fresh work can hide overload from a population that keeps arriving independently.

If retries are merely postponed and all eventually fire, a steady stream entering the wait must leave at the same average rate. At 100 retries/s and a mean wait of two seconds, about 200 callers are waiting on average by [John Little's 1961 queueing result, Theorem 1](https://bpb-us-e1.wpmucdn.com/sites.mit.edu/dist/9/2055/files/2020/05/ContentServer.pdf#page=2). This steady-state calculation cannot predict the height of a synchronized wave.

**Queue depth.** [Rebecca Isaacs et al., *Analyzing Metastable Failures* (HotOS 2025), §§2–5, Fig. 4](https://sigops.org/s/conferences/hotos/2025/papers/hotos25-106.pdf#page=4) track both queued work and callers waiting to retry. A simulated server able to handle ten requests/s received five, then fifteen, then five requests/s with five-second timeouts. Tail latency recovered with a queue bound of 35 and stayed high at 150. With the larger queue, an emulation using synthetic service times had a 20% higher post-trigger retry fraction than the simulation. The authors left the discrepancy open.

**A controlled capacity loss.** In [Lexiang Huang et al., *Metastable Failures in the Wild* (OSDI 2022), §5.2, Fig. 5](https://www.usenix.org/system/files/osdi22-huang-lexiang.pdf#page=12), a replicated database sustained about 6,200 successful inserts/s. A client timed out after three seconds and allowed four retries. Cutting primary CPU availability by 80% for ten seconds drove attempts to about 20,000/s at peak and goodput down to about 600/s. Recovery failed within the 500-second run. Nine seconds at the same cut, or ten seconds at a baseline near 4,200/s, allowed recovery. One retrying layer sufficed. This experiment varied fault severity, duration and load, leaving the effect of jitter unresolved.

## What happened in production

These cases were selected to compare mechanisms. The [Huang et al. incident survey, §2 and Table 1](https://www.usenix.org/system/files/osdi22-huang-lexiang.pdf#page=4) also selected reports for evidence of metastability. Its table marks retries for AWS4, which the accompanying list omits. Neither sample estimates how often retries cause outages in general.

### Two retrying layers and shrinking capacity

**Pokémon GO, 2016.** Slow backends caused the load balancer to retry reads. Reconnecting to unresponsive backends under heavy traffic exposed a performance problem that halved effective worldwide load-balancing capacity. Meanwhile, batches of fast errors synchronized the app's immediate retry followed by constant waits. Request spikes reached **20 times the previous global peak**. Operators isolated and expanded the affected pool, then limited admission so the application could recover. Niantic later introduced jitter and capped exponential backoff. [Cooper Bethea et al., *The Site Reliability Workbook* (O’Reilly, first edition, 2018), chapter 11, “Managing Load,” case study 1 and Fig. 11-6](https://sre.google/workbook/managing-load/#pokemon-go-on-gclb).

**Inference.** Both quick errors and slow timeouts can align callers. Unlike the finite writer experiment, new demand continued and the intermediary lost capacity. The peak compares traffic rates across time. It cannot tell us how many attempts one player made or isolate the benefit of the later timing change.

### Jitter with an expensive fallback

**Slack, 22 February 2022.** [Laura Nolan's incident report](https://slack.engineering/slacks-incident-on-2-22-22/) describes a cache disruption during a rollout. One missing group membership entry during client startup could force a query to every shard. Database timeouts prevented cache refill. Clients already used exponential backoff and jitter, yet automated retries added load. Slack restricted client startups, narrowed the query and used replicas. An early increase in permitted startups brought failures back. Operators reduced the limit and opened it in smaller steps.

**Inference.** Here the work per attempt changed. A retry limit based on warm-cache costs could admit far too much work. Track fan-out and reserve capacity for cache refill. The report establishes a contribution from retries without quantifying their share or identifying them as the sole cause.

### When repair competes with retries

**DynamoDB, 20 September 2015.** [AWS reports](https://aws.amazon.com/message/5467D2/) that a network disruption synchronized requests by storage servers for their partition assignments. Larger assignment lists already took nearly the allowed time. Late renewals made servers withdraw from customer service and retry, slowing ordinary renewals on previously healthy servers. The metadata service became too busy to process the administrative requests needed to add capacity. Pausing requests reduced retries enough to allow expansion. The reported **55%** was a customer request error rate.

**AWS, 7 December 2021.** A [regional scaling event](https://aws.amazon.com/message/12721/) triggered a surge of connections between two networks. Delays caused more attempts. A latent problem prevented adequate backoff. Congestion also deprived operators of real-time monitoring. Moving internal naming traffic helped, and operators further isolated heavy traffic and added capacity.

**Inference.** In the first case, even successful callers had to renew again. In the second, the bottleneck was on the path to the service. Neither required a deep stack of application retries. Protect administrative access and independent evidence of recovery when the normal path is saturated.

### Why instrumentation and scale matter

**Google Cloud Storage, 9 June 2015.** A [dependency default changed](https://status.cloud.google.com/incidents/NSJpAj3UY7X5vQB9mrQG). Low canary traffic missed the retry behavior that at scale produced latency, timeouts and thread pool saturation. More backend resources helped slightly. Engineers disabled the offending retries. The reported 52.7% was the average global request error rate during the incident.

**Cloudflare, 12 September 2025.** A [dashboard loop](https://blog.cloudflare.com/deep-dive-into-cloudflares-sept-12-dashboard-and-api-outage/) generated excess new calls as well as retries. Restarting the tenant service synchronized reauthentication. Adding capacity improved API availability while the dashboard remained impaired. Operators limited traffic and reverted a subsequent change. The team reported difficulty distinguishing retries from new requests.

**Inference.** A low-volume rollout can miss the failure entirely. A loop issuing fresh identities can bypass even perfect accounting of known retries. Compare user actions, new operations and attempts separately before attributing a traffic increase to any one layer.

### Individual recovery and fleet recovery

**GitHub, 17 August 2026.** A proxy concurrency limit and saturated load balancers slowed authentication. GitHub attributes delayed Copilot Token Service recovery to a client retry loop triggered by delayed replies. Traffic rose from **7–9 thousand to 70–100 thousand requests/s**. Most services recovered by 16:36 UTC. At 19:13 GitHub reported improvement after partially disabling token retries. It also reduced gateway retries, blocked incoming token traffic and reopened traffic gradually by site. The token service recovered by 21:02. [Incident report and 19:13 update](https://www.githubstatus.com/incidents/zkxwbgr0cnmx).

**GitHub, 25–26 November 2026.** During regional overload, automatic retries rescued many file transfers at the cost of longer waits. Operators moved traffic to regions with spare capacity. [Git LFS incident report](https://www.githubstatus.com/incidents/m0wvf9pt3l0l).

**Inference.** The August intervention supports the diagnosis of amplification, though several mitigations overlapped. The November report establishes individual successes without quantifying how often retries worked or whether they shortened the incident. Neither report supplies a controlled comparison of retry schedules.

## Detecting delayed recovery

1. **Count operations and attempts separately.** Group by original arrival time. Follow each group through its deadline and count later work separately. Compare downstream attempts per operation, first-attempt success, timely successes recovered on later attempts and unresolved writes. Dividing this second's attempts by this second's new arrivals can assign old retries to new demand.
2. **Locate the bottleneck.** After capacity returns, check each partition for rising queue age, costly refusals, active work past caller expiry and pending retry timers. Look for bursts separated by the timeout plus the wait. Flat fresh demand, rising attempts and falling goodput strengthen the diagnosis. A high retry count alone could reflect a continuing fault.
3. **Test the explanation.** In a controlled replay, hold fresh demand, work mix and the fault constant. Compare retries suppressed, bounded and unchanged. Measure time until queue age and timely goodput recover together. If reducing retries lowers attempts but leaves the queue growing, investigate missing capacity or excess first attempts. If goodput falls with an empty queue, some retries may have been rescuing useful work.
4. **Restore traffic in stages.** Preserve reconciliation and repair capacity. Cancel expired work where safe. Include deferred work in the returning load. Admit more while the backlog shrinks or stays clear and timely completions hold up. Reverse the last increase if queue age or timeouts climb again.

**Choose the simplest adequate policy.** When only one attempt fits, make one call and surface the result or uncertainty. For rare independent losses with ample spare capacity, one owner with a small limit and a deadline may suffice. A shared budget earns its coordination cost when many reasonable callers can collectively prevent recovery. A durable handoff is useful only when the caller can accept delay and someone owns the outstanding work.

**Evidence still needed for a new workload.** Measure spare capacity during partial failure, the cost of late work and rejection, and the chance of reaching a healthy alternative after failure. Verify how long the authority protects a repeated intent. The incident reports supply neither universal alarm thresholds nor a guarantee that a safe retry will finish in time.

Count physical attempts as well as successful logical requests.
