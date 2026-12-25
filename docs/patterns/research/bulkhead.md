# Bulkhead

Architectural study · 16 December 2026 · [Pattern catalog](../README.md)

**Which capacity survives when one workload saturates a shared dependency?** Eight dedicated checkout workers return zero timely prices if background reads hold all ten store slots. At every shared resource end-to-end, bound competing occupancy, hold time, and residual capacity.

## Reference model

Hypothetical price service sharing a `10`-slot authoritative store (distinct from [production reports](#what-survived-in-production)): **Checkout** offers `3` independent requests every `100 ms` (`30/s`), requiring `>= 1,782/1,800` (`99%`) correct prices in `<= 250 ms`/min (return unavailability if out of time; refusal, timeout, lost reply, or stale price = miss). **Preview** offers `1/50 ms` (`20/s`), lower priority, dropped on refusal/expiry with no deferred obligation. Per [Yanacek's goodput](https://aws.amazon.com/builders-library/using-load-shedding-to-avoid-overload/), count logical checkouts once (incl. pre-worker refusals) for SLO and all attempts for resource use—fast errors improve mean latency while checkouts fail.

## Where to reserve capacity

Path: `Caller → Fleet admission → Checkout (8 workers) / Preview (12 workers) → Store admission (by class) → 10-slot Price store (releases slot on stop)`. Refusal feedback lags, so the store must check occupancy itself; [cancellation](timeout-budget.md#where-time-and-cancellation-travel) stays charged until execution stops.

| Stage | Decision | Residual leak |
| --- | --- | --- |
| Ingress | Classify from authorized op; accept, wait briefly, refuse. | Connections, parsing, auth, refusals spend pre-dispatch capacity. |
| Fleet queues | Separate space/age caps; drop expired pre-run. | Shared CPU, RAM, GC pauses; one queue strands checkout behind previews. |
| Worker / transport | Hold 1 worker sending read, class, budget. | Shared pools, proxy queues, links stall checkout pre-store. |
| Store admission | Atomically claim class slot; hold until stopped. | Lock waits, I/O, cache eviction slow both classes with intact slots. |
| Return path | Release slot; bounded buffers; caller checks deadline. | Slow readers fill buffers; caller timeout frees local state while remote work runs. |

* **Normal & Little's Law:** `50 ms` hold + `<= 20 ms` overhead = `70 ms` batch clear (`< 100 ms`). By [Little's Law (`L = λW`, 1961)](https://fisherp.scripts.mit.edu/wordpress/wp-content/uploads/2015/11/ContentServer.pdf) (consistent population/interval: executing reads × hold; workers include wait), mean occupancy is Checkout `30 × 0.05 = 1.5`, Preview `20 × 0.05 = 1.0` (`L = λW` estimates mean capacity, not instantaneous queues or percentiles).
* **Shock without store classes:** Previews slow to `2 s` (`20/s` needs `40` slots; `20/s` rate cap admits all). At `0–450 ms`, `10` previews occupy all `10` slots for `2 s` (`8` checkout workers idle, `0` slots free). Checkout's minute starts at `500 ms`: batches at `500–700 ms` fill all `8` workers + queue; wait priority cannot preempt running previews → `13` batches (`500–1,700 ms`, deadlines `<= 1,950 ms`) hit **`>= 39` misses** (`> 18`/min budget).
* **Store reservation (`4` checkout / `6` preview):** 7th preview fails fast; checkout clears in `<= 70 ms` (ceiling `4/0.05 = 80 reads/s`; batch timing meets `30/s`); previews cap at `6/2 = 3 reads/s` (`>= 17/20` shed). **Lock hole:** one preview holding an exclusive price lock stalls all `4` checkout slots to `0` throughput.
* **Pooling limits:** [Smith & Whitt (1981, pp. 40–41)](https://www.columbia.edu/~ww2040/ResourceSharingBobSmith1980.pdf#page=2) prove pooling cuts aggregate loss/mean wait for Poisson arrivals and identical exponential service (no class deadlines), yet their [p. 52 counterexample](https://www.columbia.edu/~ww2040/ResourceSharingBobSmith1980.pdf#page=14) shows rare long jobs make pooled wait diverge while separate servers stay bounded. [Brooker (2025)](https://brooker.co.za/blog/2025/03/25/two-queues.html) shows head-of-line blocking—bypassing waiting previews fixes dispatch, not `10` busy slots.

## How much capacity can be lent?

Floor = usable slots minus competitors' combined max occupancy (incl. retries, hedges, fallback, repair).

| Arrangement (2 s preview shock) | Checkout floor | Trade-off & coupling |
| --- | --- | --- |
| Fixed (`4` / `6`) | `4` slots even post-lull | Idle checkout slots unused; shared store fate. |
| Bounded sharing (`3` each + `4` shared) | `3` immediate, up to `7` free; batch of `3` fits | 4th checkout can wait; lending all `10` erases floor. |
| Physical split (`4` / `6`) | Survives preview host/store loss | Extra spare capacity; shared publisher/network/failover couples both; copy needs freshness. |

[Parekh & Gallager (1993, §II)](https://www.cs.utexas.edu/~lam/396m/papers/PG1993.pdf#page=2) guarantee weighted shares on divisible fixed-rate servers, whereas indivisible reads cannot yield—lend only if floor suffices or reclaim + run + return fit deadlines. [MacCárthaigh (Route 53 shuffle sharding)](https://builder.aws.com/content/3F06NpJ8YeoIGP8VHTw4n81pFn8/workload-isolation-using-shuffle-sharding) assigns `4/2,048` virtual servers/domain (`<= 2` shared pairwise), bounding blast radius without guaranteeing throughput under multi-faults or shared hosts/dependencies.

## Scaling, failover, and recovery

* **Caller scaling:** `4` replicas × `3` local previews = `12 > 10` slots → checkout floor `0`. Enforce `6` at store or apportion (`8 × 1 > 6`; `0` strands traffic); count rolling generations, fan-out, and post-timeout work. CPU autoscalers invert under wait stalls: in [Slack's Jan 2021 outage](https://slack.engineering/slacks-outage-on-january-4th-2021/) (Nolan), network delays stalled workers, CPU fell, and autoscaling removed web capacity (Slack also tracked worker use—watch offered work, refusals, active waits, completions).
* **Failover:** Moving both classes to a `6`-slot survivor leaves `<= 2` preview slots (incl. active) for `4` checkout slots; halt previews until drained (immediate safety requires pre-reserved capacity). Verify failover route, cold-store capacity, and control plane; avoid exporting overload.

### A faster store can overload its neighbors

Under the `6`-slot preview cap, restoring hold `2 s → 50 ms` jumps ideal preview throughput **`3 → 120 reads/s`**. Unqueued discarded previews stay at `20/s`, but deferred/synchronized clients holding `6` slots full spike CPU, bandwidth, cache, and pre-gate work—pace starts alongside occupancy. Owed backlogs drain only on spare capacity (`30 − 20 = 10/s` clears [600 items in 60 s](retry-with-backoff.md#can-the-queue-drain); `20/s` = zero progress).

Short faults lock into metastable feedback ([Bronson et al., HotOS 2021](https://sigops.org/s/conferences/hotos/2021/papers/hotos21-s11-bronson.pdf); [Huang et al., OSDI 2022, pp. 75–76](https://www.usenix.org/system/files/osdi22-huang-lexiang.pdf#page=4): direct shedding in `>55%` of `22` selected incidents—recovery sample only; cache-eviction feedback in [`cache-aside.md`](cache-aside.md), dropping traffic in [`retry-with-backoff.md`](retry-with-backoff.md) / [SRE ch. 22](https://sre.google/sre-book/addressing-cascading-failures/#drop-traffic)). Ramp background traffic in steps watching timely checkouts, oldest wait/class, post-expiry reads, cache refill, and lock waits (shrinking queues can mean abandonment); revert if checkouts slip or waits grow.

## Design trade-offs

* **Failure model:** Nygard ([*Release It!*, 2nd ed. 2018, ch. 4 pp. 6, 11–12](https://media.pragprog.com/titles/mnee2/antipatterns.pdf#page=6); [ch. 5](https://www.oreilly.com/library/view/release-it-2nd/9781680504552/f_0050.xhtml); [Velocity slides 36–39](https://speakerdeck.com/mtnygard/stability-patterns-and-antipatterns); [Cognicast 106](https://www.cognitect.com/cognicast/106) geo-isolated DBs) isolates component loss. Cuervo ([SRE ch. 21](https://sre.google/sre-book/handling-overload/); SSoT: [`retry-with-backoff.md`](retry-with-backoff.md)) overcommits quotas assuming unaligned peaks (broken by coordinated recovery). [Yanacek](https://builder.aws.com/content/3EuxuD6bWtQ6gEp9FaKQfd3Z2AM/using-dependency-isolation-to-contain-concurrency-overload): if either class takes `35/50` slots, neighbor's floor is `15`.
* **Signal:** [Welsh & Culler (USITS 2003, §3.2)](https://atc.usenix.org/legacy/publications/library/proceedings/usits03/tech/full_papers/welsh/welsh_html/usits.html#sec-basic-alg) throttle on p90 entry-to-stage latency; [WeChat DAGOR (SoCC 2018, §§4.1–4.3)](https://www1.cs.columbia.edu/~junfeng/papers/dagor-socc18.pdf#page=5) (SSoT: [`retry-with-backoff.md`](retry-with-backoff.md)) uses local queue delay + propagated priorities/thresholds. Neither counts store slots. In [Welsh & Culler §4.6](https://atc.usenix.org/legacy/publications/library/proceedings/usits03/tech/full_papers/welsh/welsh_html/usits.html#SECTION00046000000000000000) (`128` users/class), differentiation cut high-priority rejection `57.6% → 48.8%` and raised low-priority `55.5% → 87.9%` while flagging [shared DB contention (§4.2)](https://atc.usenix.org/legacy/publications/library/proceedings/usits03/tech/full_papers/welsh/welsh_html/usits.html#SECTION00042000000000000000).

## What survived in production?

| System & source | Observed mechanism / metric | Transferable boundary / limit |
| --- | --- | --- |
| **Netflix PlayAPI** ([Mendiratta et al., Jun 2024](https://netflixtechblog.com/enhancing-netflix-reliability-with-service-level-prioritized-load-shedding-e735e6ce8f7d)) | Pre-body class favored user play over prefetch (some downstreams isolated). `2 s` prefetch delay (`<200 ms` normal p99): baseline lost both, canary `100%` user avail. Live `12×` Android prefetch surge: prefetch `20%`, user `>99.4%` with `>50%` throttled. | Classify speculative work pre-spend. No playback-deadline distribution or single-store proof. |
| **Databricks** ([Wang et al., Dec 2026](https://www.databricks.com/blog/fair-and-adaptive-admission-control-multi-tenant-systems)) | Scheduling-delay cap + tenant/op usage & priority across two single-tenant incidents: other-tenant avail `91.43% → 99.79%`, served p90 `327 ms → 52 ms`. | Measure neighbor avail + latency (served latency hides drops). Shared fleet, unmatched incidents, no store cap. |
| **Uber Cinnamon** ([Fig. 4](https://www.uber.com/us/en/blog/cinnamon-using-century-old-tech-to-build-a-mean-load-shedder/); [Figs. 10A–B](https://www.uber.com/us/en/blog/cinnamon-auto-tuner-adaptive-concurrency-in-the-wild/)) | 5-min test (`2` nodes, `1,000/s` × 2 tiers, `1 s` timeout): `1,000` high + `302` low successes/s. Live (`9` nodes, 1 DC): lower cap kept median handler flat while p90/p99 rose (queue wait excluded). | Handler latency without queue wait and per-class end-to-end deadlines cannot prove SLOs. |
| **Slack (Feb 2022)** (SSoT: [`retry-with-backoff.md`](retry-with-backoff.md)) | Cold cache turned startups into all-shard queries; throttling startups protected connected users; big ramp jump re-triggered faults until stepped slowly. | Request counts miss DB fan-out; [cache misses shift the bottleneck](cache-aside.md#who-limits-fallback). Qualitative only. |
| **Amazon EBS** ([AWS, 29 Apr 2011](https://aws.amazon.com/message/65648/)) | Isolated clusters shared regional control plane. Apr 21 zone fault exhausted space on replica rebuild; slow volume creation saturated regional threads. Zone halt (`02:40 PDT`) cleared other APIs (`02:50`); retries re-saturated (`05:30`) until cluster severed (`08:20`). Other zones: `<0.07%` stuck volumes, yet launches erred `~11 h` (incl. attachment bug). | Shared upstream control plane couples isolated stores; volume counts hide provisioning/failover loss. |

## Verification and simplicity

**Correctness:** trusted class, indivisible grants, 1 release/grant, no bypass. **Progress:** reachable workers, fair in-class dispatch, bounded service/return, residual capacity everywhere (checkout independent of preview; strict priority starves previews; owed work needs floor rate + backlog owner). Test under fixed checkout schedules recording logical requests, timely replies, queue age, occupancy, rejections, releases:

| Perturbation | Distinguishing observation |
| --- | --- |
| Slow previews only (workers vs store cap) | Workers alone `>= 39` misses; store cap clears batches `<= 70 ms`. |
| Post-timeout read + rolling deploy | Store charges old read; all generations `<= 6` preview slots. |
| Shared exclusive lock | Checkout misses with intact slot floor; growing wait locates bottleneck. |
| Fail over to `6` slots; restore speed ± backlog | Time to `4` checkout slots; starts/s and timely replies (incl. abandoned). |

**Keep it simple:** Homogeneous workloads need one bounded queue, concurrency cap, and early refusal; one store bottleneck needs only a store-wide preview cap. Use a [circuit breaker](circuit-breaker.md#why-the-first-failure-can-arrive-too-late) when history predicts futility; use a bulkhead to protect checkout **before the first slow call fails**.
