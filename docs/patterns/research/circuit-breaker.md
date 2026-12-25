# Circuit breaker

Architectural study · 16 December 2026 · [Pattern catalog](../README.md)

**Decide whether to dispatch after knowing which dependency is needed, before taking a scarce slot.** Share history only where it predicts the next attempt, and reserve capacity for unrelated work during detection. A breaker fails later attempts locally even with free resources—valuable when faults persist, attempts are costly, and local alternatives exist, and hardest when a peer keeps partial capacity.

## Reference model and states

Buyer submits an order draft; matching retries recover saved drafts locally without Catalog ([Orders workflow](../../../examples/messaging/orders/README.md)). New drafts need Catalog quotes; tracking calls Carrier. Carrier, shared outbound slots, and breakers are hypothetical:

`Buyer → Auth/route → Draft: local lookup → hit (snapshot) | miss → Quote breaker → Shared outbound slots → Catalog`; `Track → Tracking breaker → Shared outbound slots → Carrier` (refusal → Orders picks outcome; dispatched outcome+duration → its breaker). An entrance breaker breaks replays and tracking; separate breakers still let slow quotes fill the shared pool before the first error.

| State | Behavior & boundary |
| --- | --- |
| **Closed** | Miss takes permit+slot → Catalog; draft+replay save together. Authorized matching retry returns snapshot; conflict fails locally (neither samples Catalog). |
| **Slow successes** | Partial stall skews early observations toward fast calls while slow calls hold slots; tracking expires waiting (never blame Carrier). |
| **Open** | Completed attempts pass sample floor & error ratio → fail new drafts fast (`unavailable`); replays work; opening never reclaims active slots. |
| **Half-open** | Post-pause timer admits bounded real trials; failed trial reopens (timer permits asking; only outcome proves repair). |
| **Partial repair** | Synchronized timers flood cold Catalog (`1` trial/replica); full readmission after a lucky trial causes a second collapse. |
| **Restored** | Stagger trials, ramp admission watching latency/occupancy/errors; relapse cuts admission; close on sustained representative load (warm-key probes prove nothing). |

Staged return is a choice here: [Fowler (2014)](https://martinfowler.com/bliki/CircuitBreaker.html) closes on one trial; [Polan (Shopify, 2020)](https://shopify.engineering/circuit-breaker-misconfigured) models trial worker cost and lucky-success closure (scattering cuts coincidence without a fleet cap).

## Why the first failure can arrive too late

By [Little's Law (1961)](https://fisherp.scripts.mit.edu/wordpress/wp-content/uploads/2015/11/ContentServer.pdf) ([DOI](https://doi.org/10.1287/opre.9.3.383)), `100` quotes/s × `20 ms` = `2` slots. If **`5%` take `6 s` and succeed**, those `5` calls/s alone need **`30` slots** (`+ 1.9` for the other `95`), exhausting a `30`-slot pool with zero errors.

Timeouts bound one wait; concurrency caps bound occupancy; breakers curb future arrivals from history. [Reserving slots for Carrier](bulkhead.md#how-much-capacity-can-be-lent) protects tracking pre-timeout (provided Orders keeps ingress/local capacity; shared network loss still hits both). [Yanacek (AWS Lambda, 2022)](https://builder.aws.com/content/3EuxuD6bWtQ6gEp9FaKQfd3Z2AM/using-dependency-isolation-to-contain-concurrency-overload) caps threads waiting on new-environment placement so idle-environment reuse continues—an **occupancy signal** before failure history exists.

## Which calls should share history?

| Scope | Transfers when | Risk |
| --- | --- | --- |
| Incoming route | All requests need same peer. | Draft-entry breaker breaks replays; counting replays hides quote faults. |
| Remote operation | Capability fails across replicas. | May span distinct partitions or priorities. |
| Logical peer | Operations share fate (faster trip). | Cheap reads mask broken writes; broken writes disable healthy reads. |
| Destination host | Caller can identify & bypass bad host. | LBs hide hosts; sparser samples; rerouted load overloads survivors. |

Start Orders at **peer + remote operation**. With `1/4` equal Catalog replicas failing (`25%`), a peer cutoff `>25%` ignores it, `<25%` sacrifices `75%` healthy traffic, and host ejection adds `+33%` load per survivor. [Brooker (2022)](https://brooker.co.za/blog/2022/02/16/circuit-breakers.html): clients don't know internal shards and copying maps hurts repartitioning. Stable domain keys work: [de Water (Shopify Payments, 2022)](https://shopify.engineering/building-resilient-payment-systems) splits card circuits by merchant country for local acquirers (rationale only, no measured lift).

**State ownership** ([Montesi & Weber, 2016, Figs. 2–4](https://arxiv.org/pdf/1609.05830#page=3)): local replicas disagree; shared gateways pool sparse samples but spread misclassification, couple recovery, and need state sync; servers see aggregate load post-transport. In [Meta FOQS (2021), "Enqueue"](https://engineering.fb.com/2021/02/22/production-engineering/foqs-scaling-a-distributed-priority-queue/), the shard-owning host halts enqueue on latency/errors while ACKs stay bound to their encoded shard.

## Evidence and stop policies

Separate demand, dispatched attempts, unfinished calls, trials, refusals, and business results (`product unavailable` = peer answered; fallbacks mask failures). Breakers bias their samples: falling errors can mean open circuits, and admitting `1/100` gives `100%` trial success at `1%` goodput.

| Interaction | Impact |
| --- | --- |
| Timeouts & cancel | Short waits flag healthy calls; long waits delay trips; peer keeps running. [Cartmell (Grab, 2019)](https://engineering.grab.com/context-deadlines-and-how-to-set-them) splits call timeout, inherited deadline, and sibling cancel. |
| Retries | Final outcomes hide attempts; per-attempt weights retries. [Scott (Grab, 2018)](https://engineering.grab.com/designing-resilient-systems-part-2): order matters—each retry needs fresh admission; local refusal ends retries. |
| Load shedding | Pre-dispatch refusal ≠ peer evidence; remote background shedding ≠ interactive outage. |
| Low volume | 1 miss skews small samples; high floors never trip; time windows forget rare faults, count windows keep stale ones. |
| Biased samples | Half hosts healthy: 2 independent uniform trials succeed `1/4`; 2 pinned to 1 random host succeed `1/2`. |

**Traffic-shape shift:** [Martel (Shopify, 2026)](https://shopify.engineering/rust) merged workers into one process, breaking fixed per-shard failure counts, and adopted a one-sided binomial test (shadow-evaluated pre-enforcement) with separate concurrency and per-shop caps (retries/pinning still violate independence).

**Stop policies** (Nygard, [*Release It!*, 2nd ed. 2018, ch. 4](https://media.pragprog.com/titles/mnee2/antipatterns.pdf#page=6) & [1st ed. 2007, ch. 5 §§5.5–5.6](https://media.pragprog.com/titles/mnee/mnee-patterns.pdf#page=11): generic errors let bad input trip circuits; prefer explicit server backoff): **Discrete stop** ([Fowler](https://martinfowler.com/bliki/CircuitBreaker.html): consecutive errors—alternating fail/succeed never hits `2` despite `50%` loss—or ratio; quiet period pays for persistent faults); **Adaptive throttling** ([Cuervo, SRE ch. 21](https://sre.google/sre-book/handling-overload/); SSoT: [`retry-with-backoff.md`](retry-with-backoff.md): per-criticality demand vs acceptances with continuous recovery; counts local refusals as *demand*, never remote failures; sparse clients lack visibility); **Retry budget** ([Brooker, 2019](https://aws.amazon.com/builders-library/timeouts-retries-and-backoff-with-jitter/); SSoT: [`retry-with-backoff.md`](retry-with-backoff.md): caps extra attempts while keeping first attempts flowing; doesn't block first-attempt exhaustion; silent peers still need bounded waits).

## Production evidence

| System & source | Observed mechanism / metric | Transferable boundary / limit |
| --- | --- | --- |
| **Netflix API** ([Schmaus, 2011](https://netflixtechblog.com/making-the-netflix-api-more-resilient-a8ec62159c2d); [Christensen, 2012](https://netflixtechblog.com/fault-tolerance-in-a-high-volume-distributed-system-91ab4faae74a)) | Shared-cache bypass led DB to throttle reads; DB-read breaker tripped at **80% error rate** with **157/200 API instances** serving local query-cache fallbacks; weekly views steady. Dedicated per-dependency pools/queues/timeouts fed rolling rates; periodic trials + full readmission. | Dedicated pool exhaustion blames that peer (Orders' shared pool cannot); stale cache preserves views but breaks quotes. No trial timeline or causal proof. |
| **DoorDash** ([Meiklejohn et al., SoCC 2022, §§3.3, 7](https://christophermeiklejohn.com/publications/socc2022-preprint.pdf#page=13)) | Crawler sent malformed input; intermediary mapped input error → server error, tripping upstream service/method breaker (behind LB) for valid users. | Fine-grained placement still fails when error semantics are corrupted. |
| **AWS DynamoDB (2015)** (SSoT: [`retry-with-backoff.md`](retry-with-backoff.md); [Bronson et al., HotOS 2021](https://sigops.org/s/conferences/hotos/2021/papers/hotos21-s11-bronson.pdf#page=4); [Huang et al., OSDI 2022](https://www.usenix.org/system/files/osdi22-huang-lexiang.pdf#page=7); [`cache-aside.md`](cache-aside.md)) | Metadata retry storm blocked administrative capacity-addition calls until operators paused metadata requests. | Repair, liveness, diagnostics, and override reversal need independent capacity; idle probes never prove load capacity. |

## What would demonstrate isolation?

**Correctness:** auth before saved result, matching [request identity](../../../internal/platform/idempotency/README.md), valid freshness, 1 classification/attempt, pre-trip late replies ≠ trials, uncertain writes resolved by identity (never Catalog breaker). **Progress:** bounded concurrent trials/timeouts, eligible traffic or safe probes, returning load within warm-up capacity. In [Netflix CHAP (Basiri et al., 2017, "Concentration")](https://netflixtechblog.com/chap-chaos-automation-platform-53e6d528371f), fleet-wide fault injection diluted failure rates below trip thresholds until isolated clusters concentrated faults on few callers—inspect single controllers alongside fleet totals.

| Intervention | Required evidence |
| --- | --- |
| Slow quotes (no errors), then stop Catalog | Tracking reaches Carrier; local work keeps capacity; once open, quotes stop and no draft uses unverified prices. |
| Replay authorized draft; vary identity/input | Matching request returns snapshot with `0` Catalog calls or second writes; unauthorized/conflicting fail. |
| Restore 1 replica, then full capacity under load | Aggregate trials fit spare capacity; failed trial reopens; healthy partitions work; fresh drafts recover. |

**Repository boundary:** [Local profile](../../decisions/foundation.md#transport-decisions) has no breaker. [`tests/contract/foundation_test.go`](../../../tests/contract/foundation_test.go) checks local success during peer outage and paid lookups post-restart. [Readiness covers full API](../../decisions/foundation.md#signals-and-recovery), so routers dropping unready callers can hide local ops (direct calls ≠ routed availability). The [synthetic route probe](../../technology.md#disposable-probes) motivates the replay check in the [verification matrix](../../../tests/README.md#minimum-failure-matrix).

**Keep it simple:** Use bounded waits and isolated capacity for slow calls or non-predictive history, retry budgets for retry storms, and server-side selective shedding when the server knows available capacity.
