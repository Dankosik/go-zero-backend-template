# Cache-aside under invalidation races and cache loss

[Pattern catalog](../README.md) · [Cache decision](../../decisions/008-cache.md)

Architectural study · 16 December 2026

**A successful delete alone gives the next reader no finite freshness bound.** Cache loss preserves committed data, yet removes both the evidence to trust hits and the capacity absorbing reads.

## Read guarantees and model

Caches pay off only on reuse before change, expiry, or eviction; distinct keys gain little ([Brinkley & Chhabra, 2019, pp. 2–4](https://d1.awsstatic.com/builderslibrary/pdfs/caching-challenges-and-strategies.pdf#page=2)). Store owns committed state/key order; writers name keys; invalidator broadcasts post-commit; cache holds disposable copies; service enforces access, freshness, and fallback (sharing copies only across matching tenant, visibility, representation):

| Caller requirement | Hit justification | On cache loss |
| --- | --- | --- |
| Committed value | Faithful copy of one committed snapshot (incl. confirmed absence) | Fresh store read suffices. |
| Stated max delay | Proof of how recent a commit is included | Read a source meeting that bound. |
| Read-your-writes / monotonic | Answer `>=` session's required revision | Keep revision outside cache; enforce on fallback. |
| Linearizable latest | Linearizable read or owner check now | Bypass works only if path is linearizable. |
| Full-traffic service | Capacity for store-bound work | Store absorbs cold load, or service sheds demand. |

Plain cache-aside provides only row 1. Refusing unverifiable reads costs availability; returning stale data breaks the contract (lagging replicas do too even when bypassing cache).

## Invalidation race and absence semantics

Deleting pre-commit lets readers reload old state; deleting post-commit still loses to a paused miss-fill (writer succeeds before B starts): `A: lookup→miss → read(v7) → [pause] | Writer: commit(v8) → Invalidator: delete(empty) | A: [resume]→install(v7) | B: lookup→hit(v7)`.

Delete hit an empty slot leaving no marker; fill-if-empty still admits A's `v7` because store read and cache install are non-atomic. A overlapped the write (`v7` valid), but **B breaks linearizability** ([Herlihy & Wing, 1990, §§1–2](https://www.cs.columbia.edu/~wing/publications/HerlihyWing90.pdf); [Kleppmann, DDIA 2017, ch. 9](https://www.oreilly.com/library/view/designing-data-intensive-applications/9781491903063/ch09.html)). Unrelated B fits sequential consistency ([Lamport, 1979](https://lamport.azurewebsites.net/pubs/multi.pdf)), yet the writer's next read breaks read-your-writes, post-`v8` reads break monotonic reads, and seeing a listing while its product looks absent breaks causal order ([Bailis et al., SIGMOD 2013, §2](https://www.bailis.org/papers/bolton-sigmod2013.pdf#page=2)).

| A observed | Concurrent write | Failure mode |
| --- | --- | --- |
| Exists | Update / delete | B reads stale value or deleted item. |
| Confirmed absence | Create | Late negative fill hides creation (even from creator). |
| Store timeout / error | Any | Caching uncertainty as absence outlives outage. |

Confirmed absence needs its own TTL and create invalidation (incl. empty searches). [Lu et al. (SOSP 2015, §5.3)](https://sns.cs.princeton.edu/assets/papers/2015-sosp-lu.pdf) report missed absent invalidations and cached failures; [Brinkley & Chhabra (pp. 5–6)](https://d1.awsstatic.com/builderslibrary/pdfs/caching-challenges-and-strategies.pdf#page=5) also cache errors *as errors* to shed load (prolonging outages, never proving absence).

## Freshness bound and enforcement

TTL alone gives no bound: commit at `1 s`, paused A installs `v7` at `600 s` (`30 s` TTL) → at `629 s` misses a `628 s`-old commit (sliding TTL extends indefinitely). Under one ordered history, accepted copies reflect commits older than **`L + F + T`** (plus clock skew and client delivery): **source lag `L`** (commits through `sample - L`), **fill delay `F`** (sample to install incl. pauses/retries), **reuse `T`** (install to acceptance incl. transit; non-renewing). Or stamp source completeness time and check age at every hop (soft expiry refreshes early; hard expiry fetches qualifying source or returns unavailable; copying/failed refresh never renews evidence).

* **Publication:** Durable change logs ([Kleppmann, 2015](https://martin.kleppmann.com/2015/05/27/logs-for-data-infrastructure.html)) repair lost/reordered deletes but leave reader-fill races open. Miss-fill leases (revoked on delete, checked atomically on install) reject A's late fill, yet lagging replicas still feed new readers and in-flight replies cannot be recalled. Empty-slot version markers work only while surviving eviction/expiry.
* **Read-time:** Enforce session tickets with max written/observed revision ([Terry et al., 1994, §§3–4, 6](https://www.cs.cornell.edu/courses/cs734/2000FA/cached%20papers/SessionGuaranteesPDIS_1.html); [Kleppmann, DDIA ch. 5](https://www.oreilly.com/library/view/designing-data-intensive-applications/9781491903063/ch05.html)) on every path; advance per-replica min revision within **`D`** s of commit (stopping unchecked reads if behind; surviving eviction/reordering/delete-recreate); or run a linearizable authority check on an immutable non-reused revision ID (caching the pointer recreates the race). Convergence needs repair once writes stop: sources catch up, old fills lose permission, stale copies expire/invalidate/revalidate.
* **Cache-aside vs inline:** [Oracle Coherence 15.1.1 (ch. 15, Figs. 15-1 & 15-2)](https://docs.oracle.com/en/middleware/standalone/coherence/15.1.1/develop-applications/caching-data-sources.html) contrasts bypassable cache-aside with inline read/write-through (centralizes ordering/coalescing, adds critical-path fault). Direct writers still must invalidate, commit-before-publish crashes need reconciliation, and item writes leave derived query caches stale ([AWS DAX](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/DAX.consistency.html)).

## Production evidence

| System & source | Observed mechanism / metric | Transferable boundary / limit |
| --- | --- | --- |
| **Facebook Memcache** ([Nishtala et al., NSDI 2013, §§2–5, Fig. 6](https://www.usenix.org/system/files/conference/nsdi13/nsdi13-final170_update.pdf#page=2); contrast [Gray & Cheriton, SOSP 1989, §§2, 5](https://web.stanford.edu/class/cs240/readings/leases.pdf)) | Local deletes + commit-log broadcasts (replica deletes via replication); miss-fill leases cut peak DB load **17,000 → 1,300 queries/s** (1 week, hot keys); gutter pool (short TTL, no deletes), warm borrowing + post-delete holdoff, remote-write lag markers. | Gray & Cheriton leases delay conflicting writes (bounded skew); Facebook tokens gate only publication. Peak QPS proves neither staleness nor fleet capacity; evicting lag markers breaks safety. |
| **TAO & FlightTracker** ([Bronson et al., ATC 2013, §6.1](https://files.usenix.org/s3fs-public/cdn/atc13-bronson.pdf#page=7); [Shi et al., OSDI 2020, §§2–6, 9](https://files.usenix.org/s3fs-public/cdn/osdi20-shi.pdf)) | TAO write-through cached ahead of regional DB (eviction+reload regressed readers). FlightTracker stored per-user write tickets outside cache so stale caches fetched upstream. | A's fill token cannot tell B which writes B needs; tickets can. Relied on regional routing, dropped guarantees on fault, extreme lag incomplete. |
| **Uber** ([Pozniansky & Narayanareddy, 2025](https://www.uber.com/us/en/blog/how-uber-serves-over-150-million-reads/)) | Conditional writes hid keys (`>150M` reads/s); storage returned changed keys + commit timestamps for immediate invalidation alongside log replay. | Writes returned success on invalidation failure. Separates stale TTL from old/new row gap (paused fills add 3rd interval). |
| **Meta & Polaris** ([Lu Pan, 2022](https://engineering.fb.com/2022/06/08/core-infra/cache-made-consistent/); [Lu et al., SOSP 2015, §4.3 Fig. 10](https://sns.cs.princeton.edu/assets/papers/2015-sosp-lu.pdf#page=11)) | Bug read metadata pre-tx and version post-tx; failed delete + version-only cleanup kept stale data under current version. Polaris: **99.99999999% TAO writes consistent within 5 min**. Lu et al.: `~10%` photo-comment replica disagreement during delayed deletes. | Bind data and version atomically. Write convergence gives no per-read bound; replica disagreement hides which copy is stale. |

## Cold misses and fallback control

At `R` lookups/s and hit rate `H`, normal store load is `R(1 − H)`; cache loss multiplies load by **`1 / (1 − H)`** (`10,000/s` at `99%` hits: **`100 → 10,000` reads/s**, assuming 1 equal read/miss, no coalescing/retries/drop). Once writable, timeouts lock into a metastable loop: `misses → backing reads → queues → caller timeouts → aborted fills → misses`.

* **Experiment (SSoT):** [Huang et al. (OSDI 2022, §5.3, Fig. 6)](https://www.usenix.org/system/files/osdi22-huang-lexiang.pdf#page=13) evicted hot keys; some runs never recovered in 1 h. Skewed higher-hit workloads warmed fewer keys faster at equal QPS yet ran further above cold capacity—hit rate alone cannot predict recovery.
* **Incident:** Slack Feb 2022 cold-spare / flushed-rejoin all-shard outage → [`retry-with-backoff.md`](retry-with-backoff.md) (startup throttling, reduced fan-out, immutable-data replicas, gradual ramp).
* **Priorities:** [Brinkley & Chhabra (pp. 4–6)](https://d1.awsstatic.com/builderslibrary/pdfs/caching-challenges-and-strategies.pdf#page=4) favor independent fallback on unreachable cache; [Bronson et al. (HotOS 2021, §§2.2–3)](https://sigops.org/s/conferences/hotos/2021/papers/hotos21-s11-bronson.pdf#page=3) note read-through finishes fills post-timeout on reachable starved cache. Service-owned bounded shared fills work if outstanding loads are capped and stale fills rejected.

### Who limits fallback?

[SRE ch. 22](https://sre.google/sre-book/addressing-cascading-failures/) separates latency caches (survive cold) from capacity caches (cannot); [SRE ch. 21](https://sre.google/sre-book/handling-overload/) covers client throttling and criticality shedding ([`retry-with-backoff.md`](retry-with-backoff.md)). Enforce at three boundaries: **Readers** coalesce compatible misses (`20` replicas with [local coalescing](request-coalescing.md#a-worked-model) still emit `20` reads/key; fleet coalescing helps little across `10,000` keys) with bounded waiters/deadlines; **Store & callers** reserve write/mandatory capacity, cap aggregate work, and enforce pre-fallback limits across reads/retries/refreshes/recovery (surviving cache loss); **Service owner** sheds optional work or serves allowed copies, finishes useful fills, ramps with fill completions, rejects pre-reset tokens, and replays missed changes or flushes before reusing a disconnected cache.

## Verification and simplicity

| Exercise | Observation |
| --- | --- |
| Pause A across commit + control (+ create after absence) | B rejects stale fills when promised; control succeeds. |
| Evict markers; miss to lagging replica; inject timeout | Protected session gets required revision or unavailability; timeout never caches absence. |
| Sample hits/negatives by popularity & op | Validate against authoritative read interval (later write ≠ stale); budget probes. |
| Drop & restore cache under load | Track offered/admitted store work, completed fills, timeouts, rejections, writes, recovery. |

Use direct reads when SLOs pass, reuse is low, or authority is required (prices/quotes, inventory, payment outcomes). When concurrent duplicates dominate, coalesce in-flight reads without cached invalidation (Discord channel routing: [`request-coalescing.md`](request-coalescing.md) / [Bo Ingram](https://discord.com/blog/how-discord-stores-trillions-of-messages)).
