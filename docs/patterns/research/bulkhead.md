# Bulkhead

Architectural study · 16 December 2026 · [Pattern catalog](../README.md)

**Which capacity remains available when one workload becomes saturated?** Eight dedicated checkout workers can return zero prices on time if background reads hold all ten slots at the price store.

A bulkhead limits the share of a finite resource that one workload can occupy. To tell what survives, follow a protected request all the way to its caller. At each shared resource, ask how much the other workload can take, how long it can keep it and whether the remaining capacity can actually serve the request.

## What must still work?

Suppose checkout and speculative product previews read from the same authoritative price store through the same service fleet. A preview saves time if the shopper later buys the item. Checkout must be able to obtain a current price even if previews stop altogether.

This example, its diagram and all timing and capacity figures for the price service are hypothetical. The [production reports](#what-survived-in-production) cover different services.

| Workload | Offered demand | Useful result | When capacity runs out |
| --- | --- | --- | --- |
| Checkout | Three independent requests together every 100 ms | In each minute of sustained demand, callers receive at least 1,782 of 1,800 correct prices within 250 ms of the original request (99%). | Return an explicit unavailability result if there is no time left to finish. A refusal, timeout, lost reply or stale price counts as a miss. |
| Preview | One request every 50 ms | A preview delivered while the shopper still needs it. Checkout takes precedence. | Skip the preview on refusal or expiry. The service owes no later delivery. |

Count a logical checkout once, including requests refused before a worker saw them. Count every attempt when charging resource use. This applies David Yanacek’s [definition of goodput](https://aws.amazon.com/builders-library/using-load-shedding-to-avoid-overload/) to the protected population. Fast errors can improve aggregate response time while a customer still cannot check out.

## Where to reserve capacity

One slow read can hold a store slot, occupy a worker and leave new arrivals waiting in memory. An early admission decision limits that chain. A second decision at the store accounts for competing work from every replica. The diagram shows the protected design. The two worker pools share hosts. The dotted arrow returns capacity to its owner.

```mermaid
flowchart TD
    C["Caller"] -->|Operation and deadline| A["Fleet admission<br/>Classify and check queue space"]
    A --> Q["Checkout queue<br/>8 workers"]
    A --> B["Preview queue<br/>12 workers"]
    Q -->|Class and time left| G["Store admission<br/>Count active reads by class"]
    B -->|Class and time left| G
    G -->|Grant| D["Shared price store<br/>10 execution slots"]
    D -.->|Release on stop| G
    D -->|Result| R["Calling worker"]
    G -->|Refusal| R
    R -->|Price or unavailable| E["Caller receives outcome"]
    A -->|Full or expired| E
```

| Stage and owner | Decision and state | How interference can still cross the boundary |
| --- | --- | --- |
| Caller and ingress | The caller owns the deadline. The service derives the class from the authorized operation and decides whether to accept, wait briefly or refuse. | Connections, parsing, authentication and even rejection consume capacity before dispatch. If this path saturates, reduce attempts at the caller or classify earlier. |
| Fleet scheduler | Bound each queue by space and age. Dispatch eligible work when its worker is free. Drop expired work before it runs. | A single queue that stops at a blocked preview can strand idle checkout workers. Separate queues still share processor time, memory and process pauses. |
| Worker and outbound transport | Each worker sends one read with the class and remaining time. It holds its worker slot while waiting for the result. | A common connection wait, proxy queue or network link can block checkout before the store sees its class. The model assumes adequate transport capacity. |
| Store admission and execution | Check and claim a slot in one decision. Refuse immediately when the class has no capacity. Hold the grant until execution actually stops. | Lock waits, storage bandwidth and cache eviction can slow both classes even when the slot counts are correct. |
| Return path | The store releases its slot and returns the result. The worker hands off the reply through bounded buffers. The caller decides whether the result arrived in time. | A slow reader can fill shared output buffers. A caller timeout can release local resources while remote work is still running. |

The store’s refusal lets callers suppress later preview attempts. Feedback can arrive late. The store must still check its own occupancy. [Cancellation](timeout-budget.md#where-time-and-cancellation-travel) asks an owner to stop. Until that owner observes completion or successful cancellation, the old work remains charged to its class.

### Why separate worker pools fail

**Normal operation.** Each read holds one store slot for 50 ms. Without queueing, all other work including transport and reply takes at most 20 ms. A checkout batch clears in at most 70 ms, before the next batch arrives. Checkout occupies 30 × 0.05 = 1.5 store slots on average and previews occupy 20 × 0.05 = 1.

For a stable stream, [John D. C. Little’s 1961 proof](https://fisherp.scripts.mit.edu/wordpress/wp-content/uploads/2015/11/ContentServer.pdf) relates mean occupancy, arrival rate and mean residence time by **L = λW**. Keep the population and time interval consistent. For executing reads use the rate entering execution and time holding a slot. For workers include time waiting for the store. Multiplying offered demand by holding time estimates capacity needed to serve it all. It cannot predict an instantaneous queue or a deadline percentile.

**Shock.** Only previews slow to two seconds while holding a store slot. Sustaining 20 previews/s would now require 40 slots on average. A rate limit of 20/s still admits the whole stream. First remove the store’s class distinction and let all workers join one downstream queue. Preview callers wait at least two seconds. Checkout resumes after a quiet interval and its measurement minute begins at 500 ms.

| Elapsed time | What the components do | Capacity available to checkout |
| --- | --- | --- |
| 0–450 ms | Ten preview reads start 50 ms apart. They keep their slots for two seconds each. | All eight checkout workers are free. Store capacity falls to zero. |
| 500–700 ms | Checkout batches arrive at 500, 600 and 700 ms. Two more previews reach the store wait queue. | All eight checkout workers can be waiting. The ninth request waits in the checkout queue. All twelve preview workers are occupied too. |
| Before 2,000 ms | Even putting checkout first in line cannot interrupt a running preview. | The 13 batches arriving from 500 through 1,700 ms have deadlines no later than 1,950 ms. At least **39 misses** already exceed the minute’s allowance of 18. |

**Same shock with store admission.** Reserve four slots for checkout and six for previews. The store refuses the seventh overlapping preview. All three checkout reads can start together and finish within 70 ms. Previews can sustain at most 6 / 2 = 3 reads/s. On average, callers must give up at least 17 of the 20 previews offered each second.

Four slots give checkout a **ceiling** of 4 / 0.05 = 80 reads/s at the store. The argument about batch timing is what supports the 30 reads/s objective. Now let one preview hold an exclusive lock needed by every price read. The store can grant all four checkout slots to lock waiters. The reservation still holds while useful throughput falls to zero.

### When does pooling help?

With interchangeable workers, a common queue lets the next idle worker take any job. [Donald Smith and Ward Whitt (1981), pp. 40–41](https://www.columbia.edu/~ww2040/ResourceSharingBobSmith1980.pdf#page=2) show benefits for aggregate losses and mean waiting under their respective loss and delay models with Poisson arrivals and a common exponential service law. Neither measure guarantees a particular class its deadline.

Their [counterexample on p. 52](https://www.columbia.edu/~ww2040/ResourceSharingBobSmith1980.pdf#page=14) starts with two separate servers, each half busy. One receives increasingly rare, increasingly long jobs. In the combined queue two long jobs can occupy both servers. Across this family of examples, mean wait grows without bound under pooling while the separate systems’ combined mean stays bounded. Different job sizes *can* reverse the benefit.

[Marc Brooker’s 2025 simulation](https://brooker.co.za/blog/2025/03/25/two-queues.html) shows a different problem. When the first job in a queue needs a busy resource, it can block later jobs that could use a different, idle resource. In the price model, letting checkout bypass a waiting preview fixes that dispatch problem. It cannot free any of the ten occupied store slots.

## How much capacity can be lent?

At a resource with ten usable slots, a hard limit of seven running previews leaves at least three for checkout, including any it already occupies. With more competitors, subtract their combined maximum simultaneous occupancy. Count retries, parallel copies, fallback traffic and repair work. The result is a floor only at that resource.

| Arrangement under the same slowdown | What checkout retains | Cost and remaining exposure |
| --- | --- | --- |
| Fixed reservations of four and six | Four slots even after a long checkout lull. | Idle checkout slots stay empty while previews are refused. Both still depend on the same store. |
| Bounded sharing with three reserved each and four shared | Three slots immediately, up to seven if available. The next batch of three still fits. | Either class can use spare slots. A fourth checkout can wait. Lending all ten to previews would erase the immediate floor. |
| Physical separation with four and six | A checkout fleet with an independent four-slot serving path can survive loss of the preview hosts or store. | Each deployment needs spare capacity. A shared price publisher, network or failover target can still interrupt both. A separate copy must meet checkout’s freshness requirement. |

[Abhay Parekh and Robert Gallager (1993), §II](https://www.cs.utexas.edu/~lam/396m/papers/PG1993.pdf#page=2) show how a fixed-rate server can stay busy and guarantee a continuously backlogged flow a weighted share. Their model divides service among flows and constrains arrivals for delay bounds. A running read holding an indivisible slot cannot yield its share on demand. A loan is safe only if the protected floor suffices or reclamation, execution and return all fit the remaining deadline.

An intermediate choice limits **who can interfere**. [Colm MacCárthaigh’s account of Route 53](https://builder.aws.com/content/3F06NpJ8YeoIGP8VHTw4n81pFn8/workload-isolation-using-shuffle-sharding) describes assigning each domain four of 2,048 virtual name servers, sharing at most two with any one other domain. That bounds pairwise overlap. The virtual servers can move between physical hosts. The assignment alone gives no minimum throughput against several simultaneous failures or a shared dependency.

## What changes during scaling and recovery?

### Scaling the callers

Suppose two replicas each allow three outstanding previews against the same ten slots. Four replicas can offer twelve. If those local limits were the only protection, checkout’s guaranteed floor would fall from four to zero. Whether previews actually fill the store depends on demand, duration and scheduling.

The store can enforce six across the fleet or divide six permits among callers. With eight replicas, allowing even one preview on each exceeds six. Giving some replicas zero strands capacity when traffic lands there. A replacement must account for the old replica’s unfinished calls. Count overlapping generations during deployment as well as fan-out and work that outlives its caller.

CPU can also point the scaler in the wrong direction. [Laura Nolan’s account of Slack’s January 2021 outage](https://slack.engineering/slacks-outage-on-january-4th-2021/) describes network delays leaving workers waiting, CPU utilization falling and an initial automatic reduction in web capacity. Slack also tracked worker use. Compare offered work, refusals, active waits and completions before attributing a slowdown to too few callers.

### Failing over

Moving both classes to a six-slot survivor changes the arithmetic even if no traffic grows. Preserving four checkout slots leaves at most two for previews, including any already running there. Stop new previews until old work drains. If the survivor was full of non-interruptible reads, immediate protection required reserving capacity there before the failure.

Check the route used to shift traffic, the capacity of a cold store and who can still make a routing decision. Sending all the failed compartment’s traffic to its neighbor can export the original overload. If the survivor cannot carry the protected work alone, state which callers lose service.

### A faster store can overload its neighbors

Keep the six-slot preview cap. When the holding time returns from two seconds to 50 ms, the store’s ideal sustained preview ceiling rises from **3 to 120 reads/s**. Reaching that rate would require continuously occupied slots, immediate replacement and no other constraint.

* **Discarded previews.** In the reference model, there is no backlog. At unchanged demand only 20 new previews/s arrive. Recovery creates no extra 100 reads/s by itself.
* **Deferred work or synchronized clients.** If clients regenerate enough work to keep six slots full, completions can consume much more shared CPU, bandwidth and cache space per second. Retries and connection setup also consume resources before the store gate. Pace new starts as well as limiting occupancy.

For work the service owes, the backlog owner can drain only out of capacity above new arrivals. At 30 completions/s and 20 new items/s, [600 comparable items take 60 seconds to clear](retry-with-backoff.md#can-the-queue-drain) if those rates hold and old work receives service. At 20 completions/s there is no net progress.

A short disturbance can leave a self-sustaining failure. Misses increase store load, slow reads time out before they refill the cache, and the next requests miss again. [Bronson and colleagues, HotOS 2021](https://sigops.org/s/conferences/hotos/2021/papers/hotos21-s11-bronson.pdf) distinguish the trigger from the feedback that keeps useful throughput low. [Lexiang Huang and colleagues, OSDI 2022, pp. 75–76](https://www.usenix.org/system/files/osdi22-huang-lexiang.pdf#page=4) report direct load shedding in over 55% of their 22 selected incidents. The sample describes recovery actions and cannot establish how often all overload incidents need them.

Restore background work in steps. Watch checkout replies within deadline, oldest wait by class, active reads after caller expiry, cache refill and lock waits. Reverse the last increase if timely checkout falls or waits keep growing. A shrinking queue alone can mean that callers are giving up. [Mike Ulrich, *Site Reliability Engineering*, first edition (2016), ch. 22, “Addressing Cascading Failures”](https://sre.google/sre-book/addressing-cascading-failures/#drop-traffic) explains why recovery can require dropping traffic even after the trigger is gone.

## Where the authors differ

**What failure must the system tolerate?** Michael Nygard traces displaced load and blocked callers in [*Release It!*, second edition (2018), ch. 4, “Stability Antipatterns”, excerpt pp. 6 and 11–12](https://media.pragprog.com/titles/mnee2/antipatterns.pdf#page=6). His [ch. 5, “Stability Patterns”, opening of “Bulkheads”](https://www.oreilly.com/library/view/release-it-2nd/9781680504552/f_0050.xhtml) uses independent servers to explain containment. Both readings are excerpts. His [Velocity talk, slides 36–39](https://speakerdeck.com/mtnygard/stability-patterns-and-antipatterns) assigns two consumers separate capacity at their shared dependency. For geographic independence he [extends separation through the database](https://www.cognitect.com/cognicast/106).

Alejandro Forero Cuervo describes [quotas and propagated request criticality in *Site Reliability Engineering*, first edition (2016), ch. 21, “Handling Overload”](https://sre.google/sre-book/handling-overload/). He allows total quotas above installed capacity when simultaneous peaks are unlikely. [Yanacek’s hard and soft allocation example](https://builder.aws.com/content/3EuxuD6bWtQ6gEp9FaKQfd3Z2AM/using-dependency-isolation-to-contain-concurrency-overload) quantifies the exposure. If either class can take 35 of 50 slots, its neighbor can count on only 15.

Nygard’s geographic example requires service through loss of a component. Google’s quota example assumes a functioning backend and demand that peaks at different times. Coordinated recovery weakens that assumption. Quotas can limit damage while a reservation must remain feasible when competitors exercise their rights together.

**Which signal should trigger refusal?** [Matt Welsh and David Culler, USITS 2003, §3.2](https://atc.usenix.org/legacy/publications/library/proceedings/usits03/tech/full_papers/welsh/welsh_html/usits.html#sec-basic-alg) adjust stage admission using the 90th percentile of time from service entry through the stage. [Hao Zhou and colleagues, WeChat’s DAGOR, SoCC 2018, §§4.1–4.3](https://www1.cs.columbia.edu/~junfeng/papers/dagor-socc18.pdf#page=5) prefer local queue delay to locate overload. A slow child can inflate response time while its parent has spare capacity. Priorities travel downstream and admission thresholds return upstream so callers can refuse work earlier.

The first signal captures elapsed time that matters to a caller. The second helps locate where to intervene. Neither establishes the number of free store slots. In [Welsh and Culler’s experiment, §4.6](https://atc.usenix.org/legacy/publications/library/proceedings/usits03/tech/full_papers/welsh/welsh_html/usits.html#SECTION00046000000000000000), with 128 simulated users per class, differentiation lowered mean high-priority rejection from 57.6% to 48.8% and raised low-priority rejection from 55.5% to 87.9%. They also flag [possible contention across stages at the shared database, §4.2](https://atc.usenix.org/legacy/publications/library/proceedings/usits03/tech/full_papers/welsh/welsh_html/usits.html#SECTION00042000000000000000). Preferential admission left substantial losses even in the favored class.

## What survived in production?

### Netflix protected explicit play requests

[Anirudh Mendiratta and colleagues, Netflix, June 2024](https://netflixtechblog.com/enhancing-netflix-reliability-with-service-level-prioritized-load-shedding-e735e6ce8f7d) describe PlayAPI instances serving both explicit play requests and speculative manifest or license requests. Each instance classifies requests before reading the body. Under contention, user actions take priority and prefetch uses spare concurrency. Some downstream services already ran separate clusters for the two classes.

| Evidence in the report | Disturbance | Observed outcome |
| --- | --- | --- |
| Controlled injection, “Testing” | Two seconds of delay on prefetch calls, typically below 200 ms at p99. One baseline instance and one canary. | Both classes lost availability on the baseline. User-initiated availability stayed at 100% on the canary. |
| Live recovery, “Real-World Application and Results” | After an infrastructure outage ended, Android prefetch requests per second rose twelvefold. The authors suspect queued requests. | Prefetch availability fell as low as 20%. User-initiated availability stayed above 99.4%, even when more than half of all requests were throttled at one point. |

The transferable decision is to distinguish speculative work before it spends scarce capacity. The live report measures request availability during recovery. It gives no playback-start deadline distribution or proof of isolation through one saturated store.

### Databricks measured the other tenants

[Jiaying Wang, Gaurav Nanda and Darci Peoples, December 2026](https://www.databricks.com/blog/fair-and-adaptive-admission-control-multi-tenant-systems) compare two overload incidents at the same service early in the request path. Excess traffic from one tenant dominated each. Their controller adjusts process concurrency from scheduling delays. When slots run out, recent and active usage by tenant and operation, plus request priority, determine who gets the next slot.

For the **other tenants**, reported availability was 91.43% in the earlier incident and 99.79% with the controller. Their p90 latency for served requests was 327 ms and 52 ms respectively. The fleet remained shared. These were different incidents, with no matched load or downstream reservation demonstrated. Measuring served latency alone would exclude the requests the neighbors lost.

### Uber separated an experiment from a live slowdown

In [Uber’s five-minute production load tests, figure 4](https://www.uber.com/us/en/blog/cinnamon-using-century-old-tech-to-build-a-mean-load-shedder/), a synthetic endpoint on two shared instances received 1,000 requests/s in each of two tiers. A priority queue and an adaptive dispatch limit yielded 1,000 high-priority and 302 low-priority successes/s with a one-second timeout. The test measures how the service allocated scarce capacity.

In a [separate incident, figures 10A–B](https://www.uber.com/us/en/blog/cinnamon-auto-tuner-adaptive-concurrency-in-the-wild/), a dependency slowed and the caller reduced concurrency. Across nine nodes in one data center median handler latency held steady while p90 and p99 rose. The handler metric excluded time in the admission queue. Without per-class end-to-end outcomes the incident cannot tell us whether protected callers met a deadline.

### Slack traded new sessions for service to connected users

In [Slack’s February 2022 incident](https://slack.engineering/slacks-incident-on-2-22-22/), a cold cache turned a lookup during session startup into queries against every shard in a database partition. Slow startups consumed database capacity needed by already connected users. Operators throttled startups. Errors fell and connected users saw more normal service, while new sessions had little chance of starting. The first large increase in admission drove failures up again. Operators backed off and restored traffic in smaller increments.

This was emergency rate control over a shared store. Slack gives a qualitative outcome for connected users. Counting requests alone would have missed the increase in database work per request. A [cache miss can change the resource that needs protection](cache-aside.md#who-limits-fallback).

### Amazon EBS could serve existing volumes while replacements failed

The [AWS report of 29 April 2011](https://aws.amazon.com/message/65648/) describes separate storage clusters behind a regional control plane. After a network disruption in one zone, many nodes tried to replace replicas together and exhausted free space. Slow volume creation occupied regional threads until calls for other zones failed too.

On 21 April, operators disabled new volume creation in the affected zone at 02:40 PDT. Other EBS API metrics recovered by 02:50. Replica negotiations and retries overloaded the control plane again by 05:30. Operators began severing that cluster’s control traffic at 08:20. A dedicated control plane and finer throttling helped drain accumulated state changes.

Outside the affected zone the peak fraction of existing volumes reported stuck was **below 0.07%**. Yet launches of new EBS-backed instances in those zones saw elevated errors for about **11 hours**, including a separate attachment issue. A volume count cannot be read as request availability. Here the shared bottleneck sat upstream of separate stores. Capacity for running work offered little evidence about capacity to fail over.

## What would demonstrate isolation?

**Correctness** requires a trusted classification, indivisible grants, one release per grant and no route around the limit. **Progress** also requires reachable workers, fair dispatch within the protected class, bounded service and return times, and enough residual capacity at every shared resource. Checkout cannot depend on a preview completing first. Strict preference can starve previews indefinitely. Work with a delivery obligation needs a minimum service rate and a backlog owner.

None of the reports measures the price model’s deadline through one fully occupied shared store. The following comparisons would test the claim. Keep the same checkout arrival schedule even when replies slow down. Record offered logical requests and timely correct replies at the caller, plus per-class queue age, occupancy, rejection and actual release at each boundary.

| Change one condition | Observation that distinguishes the explanations |
| --- | --- |
| Lengthen only preview holds. Compare worker separation alone with the store reservation. | In the stated ordering, workers alone allow at least 39 misses. With the reservation, each checkout batch should clear within 70 ms. |
| Leave a read running after the caller times out. Add replicas while earlier ones drain. | The store continues charging the old read. All generations together stay within six preview slots. |
| Make both classes need one exclusive lock. | Checkout can miss its deadline with the slot floor intact. The first growing wait identifies the next shared constraint. |
| Move to six slots, then restore speed with and without queued work. | Track how quickly four checkout slots become usable. Compare new starts per second and timely replies through recovery, including clients that gave up. |

## When to keep it simple

If work has similar cost and value and callers tolerate the same losses, start with one bounded queue, a total concurrency limit and early refusal. If only previews threaten checkout and the store is the sole bottleneck, a single store-wide preview cap can preserve checkout capacity without two worker pools.

Use a [circuit breaker](circuit-breaker.md#why-the-first-failure-can-arrive-too-late) when earlier outcomes predict that another call will be futile. A bulkhead is useful when checkout must still run **before the first slow call fails**. Separate another resource only when its contention or failure can still defeat the promised outcome.

Record saturation and rejection counts separately for each pool.
