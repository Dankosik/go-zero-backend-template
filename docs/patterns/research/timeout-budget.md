# Timeout budget

[Pattern catalog](../README.md) · [Runtime budgets](../../decisions/foundation.md#client-lifetime-and-budgets) · [Service clients](../../architecture/service-clients/README.md)

Architectural study · 2026-12-16

**A caller waiting 500 ms may need the last required answer by 400 ms.** Work backwards from caller receipt and give every durable-state owner a resolution path after the wait ends.

## Why local timeouts fail

Queueing consumes lifetime before a fresh timer starts, and a child honoring only the outer deadline can reply too late for parent validation, commit, and return. A **timeout** caps wait duration; a **deadline** fixes end time; a **reserve** moves child cutoffs earlier to protect parent work.

Nygard separates connect vs. reply delay — either occupies workers fast refusal frees ([*Release It!* 2nd ed., 2018, ch. 4 pp. 11–12](https://media.pragprog.com/titles/mnee2/antipatterns.pdf#page=11)):

* **Occupancy ([Little 1961](https://bpb-us-e1.wpmucdn.com/sites.mit.edu/dist/9/2055/files/2020/05/ContentServer.pdf)):** Mean occupancy = arrival rate × mean residence. At `1,000 calls/s`, `20 -> 200 ms` lifts occupancy `20 -> 200` calls (apply per boundary; caller frees slot while callee holds one).
* **Queueing blowup (Pollaczek–Khinchine M/G/1):** Stable FCFS, Poisson arrivals, finite-variance i.i.d. service times -> mean wait scales with **`ρ / (1 − ρ)`** ([Larson & Odoni 1981, §4.7](https://web.mit.edu/course/other/urban_or_book/OldFiles/www/book/chapter4/4.7.html)): utilization `85% -> 95%` multiplies wait **`3.35×`** (higher variance worsens it; mean only, not prod p99).

Ulrich advises propagating deadlines, rechecking per stage, and reserving transit + parent work ([*SRE* ch. 22](https://sre.google/sre-book/addressing-cascading-failures/#xref_cascading-failure_latency-and-deadlines)). This template enforces that via [`rpcclient.WithReserve`](../../decisions/foundation.md#client-lifetime-and-budgets) (default `50 ms`; Orders reserves `900 ms` of `1,800 ms`) and [service clients](../../architecture/service-clients/README.md).

## Working backwards from the deadline

With deadline **`D`** and elapsed **`t`** from dispatch (remaining `D − t`), a parent needing **`S`** ms post-reply waits at most **`min(local cap, D − t − S)`** (skip if `<= 0`). Children reapply including return transit; siblings share intervals, sequential stages consume them.

**Hypothetical booking (`D = 500 ms`):** Gateway forwards to Booking, which commits intent, calls required Fares + Seats (Seats holds until explicit release) and optional Venue, then commits. Reserve `S = 100 ms` (`15` return + `75` commit/ACK + `10` validate) sets cutoffs: ACK `485`, write `410`, required answers `400` (read-only preview skipping commit waits until `475`):

| Elapsed (ms) | Left | Stage decision |
| ---: | ---: | --- |
| `0 -> 45` | `500 -> 455` | Caller sends key (`0`); Gateway `15`q+`5`fwd -> `470` (`25`); Booking `10`q+`5`auth (`45`) verifies `455 >= 15` intent + `80` min calls + `100` finalize. |
| `45 -> 60` | `455 -> 440` | Booking commits intent (`15`; existing keys take status path). Fork (`60`): required RTs `340` (`5` each way -> `330` at peer, exp `395`); Venue `110/120` cap. |
| `85 -> 185` | `415 -> 315` | Seats (`5` transit + `20`q) has `310` to `395` (`> 40` store + `20` local min); Venue accepted `155` (drop `180` or both required); Fare `185` (`215` left for Seats). |
| `195 -> 280` | `305 -> 220` | Seats commits (`10` format + `5` return -> `210`); validate `220` (`280 > 90`); write ACK `265` (`45`) + gateway return (`15`) -> delivered `280`. |

**Critical path** ([Jalaparti SIGCOMM 2013 §3 eq. 1](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/02/kwiken_sigcomm13.pdf#page=5)): **`60 + max(125, 150) + 10 + 45 + 15 = 280 ms`** (Seats sets join; slower fare swaps in; Venue still uses shared capacity).

| Policy at 60 ms fork | Latest answer | Projected finish (+100 ms tail) |
| --- | ---: | ---: |
| Fresh `400 ms` per call | `460 ms` | `560 ms` |
| Propagate caller deadline only | `500 ms` | `600 ms` |
| Propagate cutoff minus reserve | `400 ms` | `500 ms` |

**Caveats:** Reserves protect schedule, not capacity/delivery. Strict cutoffs drop viable calls (`410 ms` reply + normal `70 ms` tail = `480 ms`). Admission floors (skip Venue `<160`, required `<80`) are heuristics — only true lower bounds prove infeasibility (a `150 ms` miss mean can cache-hit in `2 ms`). Recheck after queues, before attempts, and before writes; resolve recorded intent even if all child calls skip.

## Durable-outcome races and recovery

Silence cannot distinguish lost request, paused worker, or committed write with lost reply ([Dwork, Lynch & Stockmeyer 1988, p. 288](https://groups.csail.mit.edu/tds/papers/Lynch/jacm88.pdf); [Kleppmann §1.3 p. 10](https://www.cl.cam.ac.uk/teaching/2122/ConcDisSys/dist-sys-notes.pdf#page=10); Helland/RIFL/Featonby in [Request idempotency](request-idempotency.md)).

* **Seats commits post-cutoff:** Queueing (`150` gateway + `85` Booking + `15` transit + `5` auth + `15` intent) moves fork to `270` (`230` caller left, `130` join; skip Venue; Seats `120` on arrival). Seats arrives `275`, queues `30`, passes `60 ms` check at `305` (`90` left), then stalls `165 ms` in an uninterruptible write. At `395` Seats expires; at `400` Booking skips commit, cancels (`405`), returns unresolved (`415`, `85` left); Seats commits `470` (`70 ms` post-cutoff, `30 ms` before `D`).
* **Booking commits post-caller:** Seats replies `395` (`105` left); Booking writes `405` (`95` left); `120 ms` stall outlasts `485` ACK cutoff; caller leaves `500`; Booking commits `525`. Releasing on caller timeout destroys a valid booking.

**Recovery & read-only-sibling invariant:** Booking owns recovery even if callers vanish — persisting `pending` pre-dispatch and making handler and recovery compete for one durable decision. Withhold Seats if intent ACK vanishes. If **read-only Fare** fails after both start, cancel Seats **and still reconcile possible allocation** (safety covers every dispatched mutation even when the failing branch was read-only).

| Booking evidence | Permitted action |
| --- | --- |
| No external call sent and none can start | Close declined (or refuse pre-intent). |
| Pending / unanswered write | Resolve on authoritative store (stale/missing read insufficient; keep unresolved if unreachable). |
| Booking wins pending transition | Commit booking + receipt atomically; authorized retries replay without calling Fares/Seats. |
| Recovery wins `pending -> release required` | Exclude late booking commit; ask Seats to release + block later allocations for key; mark failed post-confirmation. |

**Release before allocation:** Seats serializes both commands per key with a closed tombstone (“no seat found” without blocking delayed allocations leaks seats; [Saga choreography](saga-choreography.md#what-makes-a-release-safe)). Repeat release on lost reply; retain closure through late-arrival windows and reject stale commands beyond.

## Where time and cancellation travel

**Clocks ([Kleppmann §3.2 pp. 29–32](https://www.cl.cam.ac.uk/teaching/2122/ConcDisSys/dist-sys-notes.pdf#page=29)):** Monotonic clocks are host-local; wall clocks step.

* **Absolute cutoff:** Captures transit/buffering when synchronized; `8 ms` slow receiver overruns `8 ms`, fast clock drops viable work; subtracting skew prevents overrun via earlier exits.
* **Remaining duration:** Avoids clock sync by deducting elapsed time at send and queue from receipt, but uncounted transit accumulates (`5 ms` budget vs. `13 ms` outward+buffering starts Seats at `283` -> assumes `403` vs. `400`). [Reddit Baseplate](https://www.reddit.com/r/RedditEng/comments/pwiemc/deadline_budget_propagation_for_baseplatepy/) (Chen) updates remaining time per hop and flags uncounted transit; [Amazon](https://aws.amazon.com/builders-library/using-load-shedding-to-avoid-overload/) (Yanacek) notes requests expiring in receive buffers pre-measurement. Neither stops check-to-write pauses: enforce hard expiry at commit with a trusted clock.

**Cancellation limits:** Gateways relay disconnects, queues drop expired items, workers check pre-stage and cancel children on required-sibling failure, local timers cover lost signals ([Ulrich](https://sre.google/sre-book/addressing-cascading-failures/#cancellation-propagation-1); [gRPC](https://grpc.io/docs/guides/cancellation/)). None stops uncooperative workers or proves rollback. Uninterruptible Venue work (`180 -> 320 ms`) wastes `140 ms` if caller-private; shared cache refills need separate owner/cap/expiry — raising timeout `1 s -> 2 s` in Huang et al. ([OSDI 2022 §5.3 fig. 6](https://www.usenix.org/system/files/osdi22-huang-lexiang.pdf#page=13)) increased the disturbance needed to block recovery ([Request coalescing](request-coalescing.md#when-callers-leave); not a `2 s` rule).

## Tail probability and retries

With `Fᵢ(b) = P(branch i <= b ms)`, adding `8 ms` margin to `130 ms` costs `Fᵢ(130) − Fᵢ(122)`. Under independence, `100` branches at `99.9%` yield **`0.999¹⁰⁰ ≈ 90.48%`** joins; `99%` needs **`99.990%`** per branch. Synchronized misses give `99.9%` joins yet total failure on bad requests; pairwise correlation leaves joint tails open; shared congestion slows commits when reads exhaust budget.

* **Budgeted retries:** At `370 ms` (`30 ms` pre-join despite `130 ms` caller budget), `12 ms` backoff + `25 ms` attempt will not fit. Recompute post-backoff, count transport retries, retry only safe ops.
* **Conditional retry:** Grab ([Cartmell fig. 1.3](https://engineering.grab.com/context-deadlines-and-how-to-set-them)): `600 ms` p99 + `50 ms` median estimates `0.5%` residual (`1% × 50%`), but `90%` conditional miss under congestion raises it to **`0.9%`**.
* **Amplification & cascades:** Five layers × `3` total attempts = **`3⁵ = 243`** calls ([Brooker p. 3](https://d1.awsstatic.com/builderslibrary/pdfs/timeouts-retries-and-backoff-with-jitter.pdf#page=3) — one retry owner for cheap ops, size timeout by false-timeout rate, post-deploy failures when new conns exceeded `~20 ms` reused-conn limit; [Retry with backoff](retry-with-backoff.md)). Cuervo ([*SRE* ch. 21](https://sre.google/sre-book/handling-overload/)) caps per-request attempts and retry fraction. [Amazon SimpleDB](https://aws.amazon.com/message/65649/): lock slowdown made storage/metadata nodes time out and withdraw, blocking reentry until operators lengthened handshake timeouts and restarted metadata nodes.

## Production evidence

Google fan-out ([Dean & Barroso 2013, pp. 76–77 Table 1](https://cs.brown.edu/courses/csci2950-u/s18/papers/p74-dean.pdf#page=3)):

| Completion | Median | p95 | p99 |
| --- | ---: | ---: | ---: |
| One random leaf | `1 ms` | `5 ms` | `10 ms` |
| `95%` of leaves | `12 ms` | `32 ms` | `70 ms` |
| All leaves | `40 ms` | `87 ms` | `140 ms` |

| System & source | Observed mechanism / metric | Transferable boundary / limit |
| --- | --- | --- |
| **Google Tail at Scale** (Dean & Barroso [Table 1](https://cs.brown.edu/courses/csci2950-u/s18/papers/p74-dean.pdf#page=3), [p. 77](https://cs.brown.edu/courses/csci2950-u/s18/papers/p74-dean.pdf#page=4)) | Table 1 (`130 ms` between p95–p99 for all vs. `>p99` for `95%`). Hedging after `10 ms` cut p99.9 fetching `1,000` keys across `100` servers **`1,800 -> 74 ms`** at **`2%`** extra requests (cancel losers). | Partial counts cannot replace a seat hold; hedging diverges from [Brooker p. 4](https://d1.awsstatic.com/builderslibrary/pdfs/timeouts-retries-and-backoff-with-jitter.pdf#page=4) when spare capacity and congestion scope differ. |
| **Bing Kwiken** (Jalaparti [SIGCOMM 2013 §§2.1–2.3](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/02/kwiken_sigcomm13.pdf#page=2), [fig. 7](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/02/kwiken_sigcomm13.pdf#page=4), [§5](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/02/kwiken_sigcomm13.pdf#page=9)) | Dec 2012 (`30d`, `64` workflows): `~10%` of stages p99 `~10×` median; `~90%` of pairs Pearson `r < 0.1`, `9%` `> 0.5`. Slowest `5%` timed out doc lookup **`18.7%`** and transfer **`20.3%`** (overlapping). | Reissue gains (`§5`, `45` workflows) used independent-sampling simulation; low linear correlation != tail independence. |
| **Uber CRISP** (Zhang [ATC 2022 fig. 12](https://www.usenix.org/system/files/atc22-zhang-zhizhou.pdf#page=10)) | Driver task endpoint: lookup absent from median critical paths drove **`47%`** of p95 execution. | Trace full requests with nested calls/transit; median diagrams hide tail critical paths. |
| **Microsoft DCTCP** (Alizadeh [SIGCOMM 2010 §§2.1–2.3](https://www.microsoft.com/en-us/research/wp-content/uploads/2010/01/dctcp-public.pdf#page=2), [fig. 8](https://www.microsoft.com/en-us/research/wp-content/uploads/2010/01/dctcp-public.pdf#page=5)) | Search backends `230–300 ms` (workers `10–100 ms`), `43` rack peers -> one output queue; one loss added `300 ms` retransmit to `12.4 ms` replies. Disabling `10 ms` stagger cut `<=p95` `10×`, doubled `p99.9`. | Staggering trades median budget for extreme-tail relief; partial-result aggregation != exact mutations. |
| **WeChat** (Zhou [SoCC 2018 §§4.1–4.2](https://arxiv.org/pdf/1806.04075#page=5), [§5 fig. 6](https://arxiv.org/pdf/1806.04075#page=10)) | **`20 ms`** average queue-wait threshold + **`500 ms`** default timeout; servers return admission thresholds upstream ([Retry with backoff](retry-with-backoff.md)). Stress test shed at **`630 rps`** (response-time) vs. **`750 rps`** (queue-time). | Test-cluster rates; no per-request commit reserve. Queue wait detects overload; remaining budget judges individual viability. |

## Conditions, simplification, and reserve sizing

* **Correctness:** Valid facts at commit, exclusive ownership, durable replay, safe release; optional omissions keep contract; irreconcilable remote effects need explicit unresolved state + recovery owner.
* **Progress:** Capacity for work + recovery, bounded queues/retries, advancing timers, eventual store access; escalate exhausted recovery with evidence.
* **Simplify:** Single read -> 1 bounded wait setup->reply; shallow read tree with tiny post-join work -> inherited deadline; single local write after reads -> couple effect + replay without remote holds; async caller -> persist command, return acceptance receipt.
* **Reserve sizing:** No cited system measures joint booking/allocation/ACK/caller latency. Size `S` from measured `[last required answer -> caller receipt]` by load and class, test whether slow reads predict slow commits, and track timely goodput/s beside refusals, omissions, timeouts, post-cancel work, and late commits (success-only charts hide failures).
