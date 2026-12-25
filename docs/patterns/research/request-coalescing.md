# Request coalescing and the limits of a shared read

[Pattern catalog](../README.md) · [Cache-aside](cache-aside.md) · [Timeout budgets](timeout-budget.md) · [Retries](retry-with-backoff.md)

Architectural study · 16 December 2026

**Share a read only if every caller gets a valid answer and every required per-caller action.** The coordinator owns pending work, each caller owns its wait, and the cache decides post-group reuse. Caching reuses *completed* work; coalescing (*collapsed forwarding*) shares *pending* work—either runs alone, and tiered caches collapse across replicas.

## Who owns the read?

Reference model (inferred, illustrative versioned document): **origin** owns committed revisions; **service** owns auth, freshness, per-caller accounting; replica **coordinator** owns temporary groups and waiter lists (other replicas can still issue separate reads).

1. **Admit:** Authorize A, pick smallest reusable input, atomically join open group or create one pre-dispatch (optionally re-check external cache after creation).
2. **Join:** Authorize B, subscribe while pending; a join racing completion gets that outcome or sees closed group and restarts within budget (never hangs on notified group).
3. **Deliver:** Close admission, give remaining waiters an immutable view or private copy, retire group; enforce per-caller policy/accounting, retrying separately within budget or erroring on mismatch. Without caching, the next arrival starts fresh.

### Equivalent for which operation?

Joining is provisional: narrow grouping wastes savings; broad delivery leaks data.

| Decision | Must hold | Splitting case |
| --- | --- | --- |
| What is read? | Same resource, tenant, query, projection, representation, snapshot affecting input. | Different language bytes vs. shared neutral source. |
| Whose view? | All authorized; valid common origin authority; visibility enforced when policy requires. | A’s personal grant exposes fields B lacks; mid-flight revocation needs pre-release recheck. |
| Qualifying versions? | Revision & freshness proof satisfy every reader (`≥8` accepts `9`; pinned `=8` cannot). | Age limit needs source freshness; recent reply from lagging replica proves little. |
| Common outcomes? | Absence, errors, metadata safe for all; per-caller effects stay individual. | Hidden doc looks 404 to A, exists for B; quota refusal belongs to A; timeout ≠ absence. |

* **Non-transitivity:** A accepts `{7,8}`, B needs `=7`, C needs `=8`—each pairs with A, yet no single revision satisfies all three (split at admission or revalidate at delivery and pay extra read).
* **Authority & timing leaks:** Trusted services may fetch under service authority and filter per user, never share origin-filtered personal grants or one-use entitlements. Per [RFC 9111 §§7.2–7.3](https://www.rfc-editor.org/rfc/rfc9111.html#section-7.2), even perfect filtering leaks tenant activity via join-vs.-miss timing—separate groups pre-lookup when sensitive.

### Who may reuse the outcome?

Delivering to current waiters does not authorize caching ([RFC 9111 §§4–4.1](https://www.rfc-editor.org/rfc/rfc9111.html#section-4) collapse subject to reuse/Vary; [§3.5](https://www.rfc-editor.org/rfc/rfc9111.html#section-3.5) restricts auth reuse; [§7.3](https://www.rfc-editor.org/rfc/rfc9111.html#section-7.3) does not auto-exclude `Set-Cookie`, so protect personal metadata too):

| Origin outcome | Current callers | Later callers |
| --- | --- | --- |
| Complete / confirmed absence | Deliver to callers meeting view/freshness rules. | Separate cache policy only; creates invalidate cached absence. |
| Private / unexpected variant | Serve matches; reconsider others individually. | Bypass futile waits without storing private body. |
| Partial / degraded | Offer only if contract permits missing fields. | Keep separate from complete copies or discard. |
| Single-caller denial / quota / cancel | Settle that caller alone; others still need answer. | Never share across identities. |
| Common timeout / outage | Safe error, allowed fallback, or one budgeted retry. | Temporary retry suppression ≠ absence. |

## Consistency and invalidation races

**Linearizability race:** Authoritative monotonic document, A requires linearizable read: (1) A starts G, origin snapshots rev `7` (reply delayed) → (2) writer commits rev `8` and succeeds (invalidation delayed) → (3) B starts post-commit, joins G by key → (4) G returns `7` to both—valid for A, **illegal for B** even with caching off. Under [Herlihy & Wing (1990 p. 469)](https://www.cs.columbia.edu/~wing/publications/HerlihyWing90.pdf#page=7), no instant in B’s interval held `7`; waiters already present when a linearizable origin read starts fit inside it, while later joiners need authoritative confirmation in their interval or a fresh read. [Bayou (Terry et al. 1994 §§3.1–3.2)](https://pages.cs.wisc.edu/~remzi/Classes/739/Papers/bayou-sessions94.pdf#page=3) session guarantees (read-your-writes `≥8`, monotonic reads `≥9`) set lower bounds without ruling out newer writes.

* **Freshness lag:** Source lag `≤100 ms` pre-dispatch + B joins `80 ms` later + release `70 ms` later = `180 ms` at admission, **`250 ms`** at release—exceeding a **`200 ms`** release bound. Closing G to newcomers never bounds existing waiters’ delay; unbounded source lag gives no finite age bound.
* **Invalidation arrives first:** Rev `8` closes G, sets cache floor `8`, B starts H while G’s reply is in flight. Three independent decisions: (1) **group ownership**—G retires only its own ID (key-only cleanup can drop H or wake H with `7`); (2) **delivery**—A may read `7` unless revocation blocks pending disclosure (order release against withdrawal); (3) **publication**—cache compares+publishes atomically against invalidations/newer fills, H fetches `≥8` (assumes unambiguous versions surviving delete/recreate; even delaying writer ack until invalidation fails if a direct reader already saw `8` before B started).
* **Memcache leases:** See [cache-aside](cache-aside.md) for Facebook fill-token leases (`17,000 → 1,300` queries/s)—guards publication and limits fill concurrency without proving what B may read directly from G.

## When callers leave

Each group holds a finite work deadline independent of subscribers (late joins never extend it); callers keep personal deadlines and detach if remaining wait exceeds budget.

| Event | Coordinator action | Remaining obligation |
| --- | --- | --- |
| A starts, B joins, A disconnects | Detach A; continue for B under group authority. | A’s cancel is local; B gets eligible result or origin error. |
| Last waiter B leaves pre-done | Close admission, request cancel if no other owner. | Racing join keeps alive or sees closed group; drop late reply; cancel lags. |
| Cache still needs fill | Cache owner with budget/deadline holds explicit interest. | Validate publication at zero waiters; stop on expiry/budget loss. |
| Origin stalls / coord fails | Expire group or let caller deadlines detect loss; bound recovery. | End every wait; account for still-running old attempts under replacements. |

* **Last-departure policy:** [ASP.NET HybridCache](https://learn.microsoft.com/en-us/aspnet/core/performance/caching/hybrid?view=aspnetcore-11.0) cancels when all callers cancel (instance-local even with shared cache), matching [Ulrich (SRE 2016 ch. 22)](https://sre.google/sre-book/addressing-cascading-failures/) on stopping doomed branches; [Bronson et al. (HotOS 2021 §§2.2–3)](https://sigops.org/s/conferences/hotos/2021/papers/hotos21-s11-bronson.pdf#page=4) finish fills so timeouts don't pin caches cold—give cache fills an explicit origin share so abandoned unique keys cannot starve traffic.
* **Cache-eviction timeout ([Huang et al. OSDI 2022 §5.3 Fig. 6](https://www.usenix.org/system/files/osdi22-huang-lexiang.pdf#page=13)):** Evicting popular entries under load, raising timeout **`1 s → 2 s`** needed a larger disruption to prevent 1 h recovery (supports feedback loop; didn't compare shared-read cancel policies).
* **Waiter bypasses:** [NGINX `proxy_cache_lock_age`](https://nginx.org/en/docs/http/ngx_http_proxy_module.html#proxy_cache_lock_age) admits one extra upstream fill for an aging fetch; [`proxy_cache_lock_timeout`](https://nginx.org/en/docs/http/ngx_http_proxy_module.html#proxy_cache_lock_timeout) lets expired waiters bypass without caching—charge bypasses to the shared origin limit or synchronized expiries recreate the burst.

## Load reduction and tail amplification

Coalescing inverts fan-out ([Kleppmann *DDIA* ch. 1 pp. 11–16](https://api.pageplace.de/preview/DT0400.9781491903117_A29629813/preview-9781491903117_A29629813.pdf#page=33)): one slow call delays many callers. [Ahmadi et al. (2019 §§I, III](https://arxiv.org/pdf/1903.06419#page=1), [eq. 15)](https://arxiv.org/pdf/1903.06419#page=5) relate NDN forwarding to store-miss probability and expected arrivals during download.

### A worked model

Single eligible key, no cache, Poisson `λ`/s, fixed `D` s, no failures/retries: cycle `1/λ + D` serves **`1 + λD`** callers/read → origin rate **`λ / (1 + λD)`**, saved **`λD / (1 + λD)`**; across `N` uniform replicas: **`λ / (1 + λD/N)`** (sum per key—pooling unrelated keys overstates savings). Hypothetical **1,000 req/s**, **`D = 100 ms`**:

| Distribution | Origin reads/s | Avoided |
| --- | ---: | ---: |
| Independent reads (ample capacity) | 1,000 | 0% |
| 1 hot key, 1 coordinator | 9.9 | 99.0% |
| 1 hot key, 10 uniform replicas | 90.9 | 90.9% |
| 10,000 equal keys, 1 coordinator | 990.1 | 1.0% |

* **Bounds & thresholds:** Unique bursts save 0%; synchronized segment edges enlarge groups; lower contention can shorten `D`. High-load origin rate approaches **`N/D`** (exceeded by replacements/bypasses/retries—not admission control). Even **`λD = 0.1`** saves **~9%** (pays on costly reads, loses when replies prove private).
* **Tail & occupancy:** Uniform followers wait `D/2` → combined follower wait/fetch **`λD²/2`** (doubling `D` quadruples wait). By [Little’s Law (2011 pp. 536–537)](https://people.cs.umass.edu/~emery/classes/cmpsci691st/readings/OS/Littles-Law-50-Years-Later.pdf), the 1-key row holds **0.99** active origin slots (`9.9×0.1`) vs. **50.5** waiters (`9.9×(0.1+100×0.05)`)—counting pending keys hides retained state. With 99 reads @ 10 ms (990 ms) and **1% @ 1 s** (1,000 ms), that 1% attracts **~50% of followers** (hidden by per-origin histograms). [Atre et al. (SIGCOMM 2020 §§1–2.3)](https://www.niravatre.com/files/sigcomm2020-atre.pdf#page=1) found ignoring delayed hits underestimated CDN latency by **22–36%** (hit-rate modeling error, not penalty vs. independent reads).
* **Failure variance & bounds:** For **100** callers @ independent **1%** failure, separate calls have variance **0.99** vs. **99** coalesced (group size `g` multiplies variance by **`g`**; real failures correlate and load shifts probability). Give one layer budgeted group retries instead of 100 lockstep caller retries—see [retry with backoff](retry-with-backoff.md) (SRE ch. 21/22 retries & budgets) and [timeout budget](timeout-budget.md) (Dean & Barroso hedging across healthy replicas). Separately cap active keys, origin attempts, waiters/key, retained bytes; reserve unrelated capacity; detach expired callers without owner notice; enforce limits/cancel at origin; bound continuous invalidations.

## Production systems

| System & source | Observed mechanism / metric | Boundary / limit |
| --- | --- | --- |
| **Facebook Live** ([2015](https://engineering.fb.com/2015/12/03/ios/under-the-hood-broadcasting-live-video-to-millions/)) | **3 s** segments; **~1.8%** missed edge cache (storm risk at 1M viewers); edge collapsed to origin cache, which collapsed across edges; queued viewers answered as hits. | 1.8% is motivation, not isolated reduction; “hits” include origin wait. |
| **Discord** ([Ingram 2023](https://discord.com/blog/how-discord-stores-trillions-of-messages)) | Intermediary routed by channel ID and attached concurrent row readers to one worker, curbing hot-partition spillover. | Channel ID locates peers without equating distinct messages; concentrates subscriber load; no isolated latency metric; auth/cancel unspecified. |
| **Google `groupcache`** ([OSCON 2013 slides 13,44,48,51–52,59](https://go.dev/talks/2013/oscon-dl.slide); [README](https://github.com/golang/groupcache#comparison-to-memcached)) | Aligned immutable chunks (blob ref + offset) shared across distinct range reads; designated peer collapses local+remote loads, falling back locally on failure. | Assumes immutable key value; fallback breaks single-read guarantee across partitions; auth order & savings unisolated. |
| **Fastly, Varnish & Squid** ([Fastly hit-for-pass](https://www.fastly.com/documentation/guides/concepts/cache/request-collapsing/#hit-for-pass), [queues](https://www.fastly.com/documentation/guides/concepts/cache/request-collapsing/#long-queue-times-and-cascading-failures), [Crim 2025](https://www.fastly.com/blog/request-collapsing-demystified); [Varnish 5.0](https://www.varnish.org/docs/whats-new/changes-5.0/), [5.1](https://www.varnish.org/docs/whats-new/changes-5.1/); [Squid](https://www.squid-cache.org/Doc/config/collapsed_forwarding/)) | Private replies serialize waiters (**10×200 ms = 2 s** for 10th) unless *hit-for-pass* markers release parallel calls. Varnish 5.0 allowed later refills; 5.1 restored conditional checks for large objects. Crim/Squid warn against speculative waits when unshareable rates run high. | Parallel release trades queue serialization for origin bursts; split predictable private reads pre-queue. |
| **Cloudflare & Fastly streaming** ([Levine 2019](https://blog.cloudflare.com/introducing-concurrent-streaming-acceleration/); [Fastly](https://www.fastly.com/documentation/guides/concepts/cache/request-collapsing/#streaming-miss)) | Readers stream as one fetch writes; for **one video customer**, Cloudflare p99 lock wait fell **1.5 s → ~0**. Fastly streams prefix+live while fresh, starting new fetch on expiry while active readers finish. | Single TTFB component for one customer; needs prefix-safe disclosure, interrupt handling, bounded per-reader buffers. |

## When is a simpler design enough?

With an existing copy, probabilistic early refresh ([Vattani et al. VLDB 2015 §§1–2](https://www.vldb.org/pvldb/vol8/p886-vattani.pdf)) skips coordination (no arrival guarantee), while [Nottingham (2009)](https://mnot.net/blog/2009/cache-win) & [RFC 5861 §§3–4](https://www.rfc-editor.org/rfc/rfc5861.html#section-3) (`stale-while-revalidate` / `stale-if-error`) serve bounded stale copies where permitted—neither handles cold starts or hard invalidations.

| Workload evidence | Smallest useful choice | Remaining cost |
| --- | --- | --- |
| Rare overlap, cheap/personal reads, strict per-call freshness | Independent reads + concurrency cap + bounded wait/reject | Every admitted call spends origin capacity. |
| Post-completion reuse acceptable | Ordinary cache | Freshness, invalidation, cold-miss herds. |
| Expensive eligible overlap within one replica | Local coalescing (cache only if post-group reuse matters) | Cross-replica dupes; one slow fetch stalls group. |
| Material cross-replica overlap | Route by key to common owner or shared tier | Hops, hot owner, failover/recovery (lock alone returns no value). |

**Verify locally:** Compare vs. bounded independent reads at identical arrival times/capacity by eligible key and replica; measure origin attempts (incl. fallbacks), valid deliveries, waits, departures, rejections, and caller percentiles across hot bursts, unique keys, stalled origin, unshareable replies, and delayed-invalidation races.
