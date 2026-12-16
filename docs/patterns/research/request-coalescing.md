# Request coalescing and the limits of a shared read

[Pattern catalog](../README.md) · [Cache-aside](cache-aside.md) · [Timeout budgets](timeout-budget.md) · [Retries](retry-with-backoff.md)

**Architectural study · 16 December 2026**

**Share a read only if each caller can receive a valid answer and the service still performs every required action for that caller.** The coordinator owns the work, each caller owns its wait, and the cache decides whether a result may outlive the group.

## The gap before the first hit

Imagine a thousand viewers requesting a new video segment before the first copy arrives. Even a cache large enough to hold the whole broadcast can forward a thousand misses. If those reads compete for the same resources, they can slow the first fill and expose still more arrivals to the miss.

**Production account.** [Facebook Engineering, 2015, “Solving the thundering herd problem”](https://engineering.fb.com/2015/12/03/ios/under-the-hood-broadcasting-live-video-to-millions/) describes three-second segments. About 1.8% of requests got past the edge cache, a concern for broadcasts with a million viewers. The edge forwarded the first miss to an origin cache and queued other viewers of the segment. Once the segment arrived, the edge stored it and answered the queue as cache hits. The origin cache repeated the process across edges before contacting the stream server. The percentage describes the motivation. The account gives no before-and-after reduction attributable to coalescing.

**A viewer counted as a hit may have waited for the origin.** Ordinary caching reuses completed work. Request coalescing, called *collapsed forwarding* at a proxy, lets overlapping requests share pending work. Either can operate alone. The second cache in the broadcast path also shows how to combine independent local groups.

## Who owns the read?

**Reference model, inferred.** The diagram and the traces below are a proposed design for a versioned document read. They do not reconstruct any one deployment. Each replica has a coordinator. The origin owns committed revisions. The service owns access and freshness decisions. A group is the temporary record of one read and its waiters.

```text
 Caller A ─ request, deadline ─┐
                               ├──► Service on replica 1
 Caller B ─ request, deadline ─┘     │  authorize each caller, select common input
                                     │  join or start, detach on departure
                                     ▼
                               Coordinator 1 ───── one read ──────► Origin
                               group, waiters,                      │  ▲
                               work deadline ◄── value, revision ───┘  │
                                     │           or failure            │
                                     ▼                                 │
 A and B ◄─ individual replies ─ Service checks each result            │
                                                                       │
 Caller C ──► Service on replica 2 ──► Coordinator 2 ── another read ──┘
```

1. **Admit.** The service checks A’s access and identifies the smallest reusable input. If no suitable completed copy exists, the coordinator registers a group before dispatching its read. Selecting an existing group or creating one is a single decision within that coordinator. If a separate cache could have filled between the miss and group creation, the new owner can check it again before reading the origin.
2. **Join.** B passes its own checks and registers an interest while the read is pending. A join racing completion either obtains that outcome or observes a closed group and starts over within budget. B cannot be left waiting on a group that has already notified its members. C can trigger a second read elsewhere.
3. **Deliver.** The coordinator closes admission, hands the outcome to the remaining waiters and retires this group. The service checks the result against each request and accounts for each caller. Each recipient gets an immutable view or a private copy. If the result is unsuitable, the service can try a separate read within the remaining budget or return an error. Without a cache, a later arrival starts a new read.

### Equivalent for which operation?

**Joining is provisional.** The service must have authority to do the common work. It may still discover that only some waiters can use the answer. A conservative grouping rule can miss savings. An overly broad delivery rule can disclose data.

| Decision | What must hold | Example that changes the decision |
| --- | --- | --- |
| What is being read? | The same resource, tenant, query, projection, representation and snapshot where these affect the shared input. | Two language editions need different bytes. Two renderings can use one language-neutral source. |
| Whose view is it? | Each caller is entitled to the operation. The origin read uses an authority valid for the common input. The service enforces each recipient’s visibility at the time its policy requires. | A document opened with A’s personal grant may contain fields B cannot see. If revocation takes effect before release, check again then. |
| Which versions qualify? | The returned revision and evidence of freshness satisfy each reader. A reader requiring at least revision 8 can use 9. A reader pinned to 8 cannot. | An age limit needs evidence of how current the source was. A recent reply from a lagging replica proves little. |
| Which outcomes are common? | Absence, errors and metadata must be safe to disclose to each recipient. Per-caller effects still happen individually. | A hidden document can look absent to A and exist for B. A quota refusal belongs to A. An origin timeout establishes no absence. |

Compatibility with the first caller can be misleading. A accepts revisions 7 or 8. B needs exactly 7 and C needs exactly 8. Each can pair with A, yet no single revision satisfies all three. Either separate them at admission or check the result for each waiter and accept the cost of another read.

Two users with different permissions may share a read of the same internal document if a trusted service can fetch it under its own authority and independently filter each view. If the origin filters by the initiating identity, the input itself can differ. B cannot inherit A’s grant. A read that also consumes a one-use entitlement needs a separate decision for each use.

The timing of the access check matters. [RFC 9111, §§7.2–7.3](https://www.rfc-editor.org/rfc/rfc9111.html#section-7.2) describes how cache timing can reveal earlier activity. **Deduction.** Even if the service filters the final body perfectly, the difference between joining an active read and starting a new one may reveal another tenant’s activity. Where that fact is sensitive, separate the groups before lookup. Filtering at delivery comes too late.

### Who may reuse the outcome?

The service makes two decisions. It can accept an answer for a waiting reader without granting permission to store it for future readers. These are the rules for the reference model.

| What the origin returned | Current callers | Later callers |
| --- | --- | --- |
| Complete value or confirmed absence | Deliver to readers whose view and freshness rules it satisfies. | Only under a separate cache policy. Creation can invalidate a previously correct absence. |
| Private result or unexpected variant | Serve only matching recipients. Reconsider the others individually. | Avoid repeating a futile wait for that variant without retaining the private body. |
| Partial or degraded result | Offer it only where the contract permits the missing data. | Keep it separate from complete results or discard it. |
| One caller’s denial, quota refusal or cancellation | Settle that caller alone. Other readers still need an answer. | Carry no decision across identities. |
| Common timeout or unavailable origin | Return a safe failure, use an allowed fallback or let one owner retry. | A temporary decision to suppress retries conveys no information about whether the document exists. |

[RFC 9111, §§4–4.1](https://www.rfc-editor.org/rfc/rfc9111.html#section-4) lets an HTTP cache collapse requests subject to reuse rules. The response can reveal further dimensions of variation. Incompatible requests may still need forwarding. [Section 3.5](https://www.rfc-editor.org/rfc/rfc9111.html#section-3.5) restricts reuse across authenticated requests. A response that sets a cookie is not automatically excluded from caching under [§7.3](https://www.rfc-editor.org/rfc/rfc9111.html#section-7.3). The service must protect personal metadata as well as the body.

## The write that beats the reply

**Hypothetical failure.** Assume an authoritative document with monotonically increasing revisions. A requires a linearizable read. Its origin request has taken a snapshot, but the reply is delayed. B makes the same request on the same replica.

| Order | What happens | What the participants know |
| --- | --- | --- |
| 1 | A starts group G. The origin reads revision 7. | G is pending. No completed value need exist anywhere in the service. |
| 2 | A writer commits revision 8 and receives success. The invalidation is delayed. | The origin has advanced. The coordinator still sees G. |
| 3 | B starts after the write completed. A lookup by document alone attaches B to G. | A and B overlap, but B’s entire read is after the write. |
| 4 | G returns 7. A naive coordinator delivers it to both callers. | A can legitimately see 7. B cannot. Even disabling cache insertion would leave the error intact. |

[Maurice Herlihy and Jeannette Wing, *Linearizability*, 1990, definition on p. 469](https://www.cs.columbia.edu/~wing/publications/HerlihyWing90.pdf#page=7) require a legal sequential history respecting real-time precedence. In this example A can take effect at the snapshot. There is no instant in B’s interval at which 7 was current.

**What would suffice?** For otherwise equivalent readers already waiting when a linearizable origin read starts, its observation falls inside every request that lasts through completion. A later joiner needs evidence that the answer was valid during its own interval. An authoritative check during B’s request that the exact revision is still current could supply it. Otherwise start a qualifying read or decline.

[Douglas Terry et al., *Session Guarantees for Weakly Consistent Replicated Data*, 1994, §§3.1–3.2](https://pages.cs.wisc.edu/~remzi/Classes/739/Papers/bayou-sessions94.pdf#page=3) distinguish seeing one’s own writes from preserving what earlier reads have seen. In this single ordered history, a session that wrote 8 may require at least 8. A session that already read 9 may require at least 9. Neither lower bound establishes that no later write has completed.

**A time limit has a reference point.** Suppose a source guarantees that its snapshot includes every commit up to 100 ms before dispatch. B joins 80 ms later and the service releases the answer 70 ms after that. The worst-case lag is 180 ms at admission and 250 ms at release. A 200 ms limit measured at release needs better evidence or another read. Closing a group to late arrivals cannot protect earlier waiters from a delayed reply. Without a bound on source lag, even an immediate reply proves no finite age bound.

### What changes when the invalidation arrives first?

Suppose the writer’s notice reaches the coordinator before step 3. The coordinator closes G to new arrivals. The cache, if present, records revision 8 as the minimum for a new fill. B starts group H while G’s old reply is still in transit. Three independent decisions matter.

* **Group ownership.** G may settle its original waiters. It may retire only its own record. A late completion indexed solely by document could remove H or wake H’s waiters with G’s result.
* **Delivery.** A can still use 7 under the stated contract. If a withdrawal must stop pending disclosures, the service must order the decision to release data against that withdrawal. A check at admission alone cannot do this.
* **Publication.** An optional cache must reject G’s obsolete fill. The cache owner must compare and publish as one ordered action against invalidation and newer fills. Merely checking before sending the fill leaves a race. H must also obtain data at least as new as 8, even if its source lags.

This assumes the revision describes the exact data, survives deletion and recreation without ambiguity, and covers all inputs that can change the answer. Losing the version evidence or missing a notice on another replica defeats a purely local check. Revalidate at the authority when the promise requires it.

Even delaying the writer’s acknowledgement until invalidation can leave a gap. Suppose another reader sees 8 directly at the origin and finishes before B starts. B must respect that completed read too. For a linearizable history the service cannot return 7 to B merely because the writer is still awaiting acknowledgement.

**Production comparison.** [Rajesh Nishtala et al., *Scaling Memcache at Facebook*, NSDI 2013, §3.2.1](https://www.usenix.org/system/files/conference/nsdi13/nsdi13-final170_update.pdf#page=4) describe a cache granting a fill token on a miss. Deletion revoked the token. Limiting grants made other readers wait and retry the cache instead of subscribing to a returned value. For a week of misses on selected herd-prone keys the authors report peak database demand of **17,000 queries/s without leases and 1,300 with leases**. The mechanism protects publication and reduces competing fills. The measurement does not establish what B may read directly from G.

## When callers leave

**Reference policy.** Give the group a finite work deadline independent of any one subscriber. A late join cannot extend it. Each caller retains its own shorter or longer deadline. A caller that cannot afford the remaining wait may leave immediately.

| Event | Coordinator action | Remaining obligation |
| --- | --- | --- |
| A starts the read, B joins, A disconnects | Release A’s interest. Continue for B under the group’s own authority. | B can receive an eligible result or an origin error. A’s cancellation is local. |
| B is the last waiter and leaves before completion | With no other owner, close admission and request cancellation. | A racing join either keeps the work alive or sees a closed group. Discard a late reply. Cancellation may take time to reach the origin. |
| A cache still needs the fill | A cache owner with capacity and a deadline may retain an explicit interest. | Validate publication even with zero waiting callers. Stop if the fill loses its purpose or budget. |
| The origin stalls or the coordinator fails | Expire the group or let callers detect loss through their own deadlines. Permit bounded recovery. | Finish each wait with a result or failure. Account for old attempts that may still run when a replacement starts. |

**Why the last departure is a policy choice.** [Microsoft’s documented shared-load contract](https://learn.microsoft.com/en-us/aspnet/core/performance/caching/hybrid?view=aspnetcore-11.0) signals cancellation when every waiting caller cancels. Its coordination is local to one instance even when stored values are shared. [Mike Ulrich, *Site Reliability Engineering*, 1st ed., 2016, ch. 22, “Cancellation propagation”](https://sre.google/sre-book/addressing-cascading-failures/) argues for stopping branches of a request that can no longer succeed.

[Nathan Bronson et al., *Metastable Failures in Distributed Systems*, HotOS 2021, §§2.2–3](https://sigops.org/s/conferences/hotos/2021/papers/hotos21-s11-bronson.pdf#page=4) argue for letting a cache fill finish after the application gives up. If every miss times out before a fill, the cache stays cold and overload sustains itself. Both arguments turn on who can still benefit. A cache filling for future readers is an additional consumer. Give these fills a share of the origin budget so abandoned reads on distinct keys cannot consume it all.

**Controlled experiment.** [Lexiang Huang et al., *Metastable Failures in the Wild*, OSDI 2022, §5.3, figure 6](https://www.usenix.org/system/files/osdi22-huang-lexiang.pdf#page=13) evicted popular entries from a test application’s cache. At a given request rate, extending the timeout from one to two seconds meant a larger disruption was needed to prevent recovery within an hour. This supports the proposed feedback mechanism. The experiment did not compare policies for cancelling shared reads.

**Two ways to stop waiting.** [NGINX’s cache documentation](https://nginx.org/en/docs/http/ngx_http_proxy_module.html#proxy_cache_lock_age) describes separate limits. An old fill can admit one more upstream attempt. A waiter reaching [its own limit](https://nginx.org/en/docs/http/ngx_http_proxy_module.html#proxy_cache_lock_timeout) can go upstream independently, with no right to populate the cache. In the reference model many waiters can expire together. Charge every bypass to the same origin limit, or the timeout itself can recreate the burst.

## How much work disappears?

[Martin Kleppmann, *Designing Data-Intensive Applications*, 1st ed., 2017, ch. 1, “Describing Load” and “Describing Performance,” pp. 11–16](https://api.pageplace.de/preview/DT0400.9781491903117_A29629813/preview-9781491903117_A29629813.pdf#page=33) chooses load parameters for the architecture and measures response times at the client, including queueing. His fan-out example has one caller waiting for the slowest of many calls. Here the dependency runs the other way. One slow call can delay many callers.

[Mahdieh Ahmadi, James Roberts, Emilio Leonardi and Ali Movaghar, *Impact of Traffic Characteristics on Request Aggregation in an NDN Router*, 2019, §§I and III](https://arxiv.org/pdf/1903.06419#page=1) separate a store of completed content from a table of pending names. Only a miss in both travels upstream. Their [equation 15](https://arxiv.org/pdf/1903.06419#page=5) relates forwarding to the probability of missing the store and the expected additional requests during a download. They model traffic locality and assume downloads receive responses.

### A worked model

**Deduction.** Consider one eligible key at one coordinator, with no retained value. Assume independent Poisson arrivals at rate λ per second, a fixed read duration D seconds, negligible coordination time, unlimited waiting, no failures and no retries. A cycle waits on average 1/λ seconds for its first arrival, then spends D seconds reading. It serves **1 + λD** callers on average with one read. The long-run origin rate is **λ / (1 + λD)**. Relative to one read per arrival the fraction saved is **λD / (1 + λD)**.

For N replicas with independent uniform routing, each receives λ/N for that key. Summing their rates gives **λ / (1 + λD/N)**. For multiple keys, apply the formula separately and sum. Pooling unrelated demand into one rate overstates savings.

**Hypothetical traffic.** Keep total demand at 1,000 requests/s and the read at 100 ms. Each independent read costs the same.

| Distribution | Origin reads/s | Reads avoided |
| --- | ---: | ---: |
| Independent reads with sufficient capacity | 1,000 | 0% |
| One hot key, one coordinator | 9.9 | 99.0% |
| Same key, ten independent replicas with uniform routing | 90.9 | 90.9% |
| 10,000 equally popular keys, one coordinator | 990.1 | 1.0% |

A burst of unique keys saves nothing. Conversely, viewers arriving together at a segment boundary can create much larger groups than a daily average predicts. Cache misses need not be Poisson, and reducing origin contention may shorten D itself. Under the model, as demand for one key grows, the origin rate approaches N/D. Overlapping replacements, bypasses and retries can exceed it. This limit cannot substitute for admission control.

**Does it pay?** At λD = 0.1 one coordinator still saves about 9% of reads. That may pay for a local lookup if each avoided read is expensive. Even λD well above one can be a poor trade when many results turn out to be private. Frequency of overlap determines potential savings. It says nothing about whether an answer is safe.

### Who pays for a slow read?

A follower arriving uniformly within a fixed fetch waits D/2 on average. Doubling D doubles expected followers and quadruples their combined waiting time per fetch, **λD²/2**. This counts time spent waiting, without claiming that separate reads would have been faster.

[John Little, *Little’s Law as Viewed on Its 50th Anniversary*, 2011, pp. 536–537](https://people.cs.umass.edu/~emery/classes/cmpsci691st/readings/OS/Littles-Law-50-Years-Later.pdf) relates mean occupancy in steady state to arrival rate times mean time in the system. Apply it separately to **origin reads** and **waiting callers**. In the one-key, one-coordinator row, 9.9 reads/s lasting 100 ms occupy about 0.99 origin slots on average. The initiator waits 100 ms, and the group attracts an average of 100 followers who wait 50 ms each on average. Multiplying 5.1 seconds of combined waiting per group by the group rate gives **50.5 callers** waiting on average. Counting one pending key misses most of the retained state.

**Variable-duration example.** Keep arrivals independent. Suppose 99 out of 100 reads take 10 ms and one takes a second. The fast reads occupy 990 ms together. The single slow read occupies 1,000 ms. It therefore attracts about half of all followers in expectation, despite accounting for 1% of origin attempts. A histogram with one observation per read hides how many people experienced the delay.

[Nirav Atre, Justine Sherry, Weina Wang and Daniel Berger, *Caching with Delayed Hits*, SIGCOMM 2020, §§1–2.3](https://www.niravatre.com/files/sigcomm2020-atre.pdf#page=1) charge each follower the remaining fetch time. Their trace simulations report **22–36%** latency underestimation in CDN scenarios when delayed hits were ignored. This is a modeling error in estimates based on hit rate. It does not measure a penalty against independent reads. The forwarding model and the latency study count different consequences of the same overlap.

## Where production systems put the boundary

### Route together, then decide what matches

[Bo Ingram, Discord, 2023, “Data Services Serving Data”](https://discord.com/blog/how-discord-stores-trillions-of-messages) reports that heavy reads on a single partition delayed unrelated queries. An intermediary between the API and database started a worker for a row and let simultaneous readers subscribe. Upstream routing used the channel identifier to bring requests to the same instance. Ingram reports fewer hot-partition problems, with some remaining. The account gives no isolated latency effect for coalescing.

**Transfer.** A channel determines where to look for peers. It does not make different messages interchangeable. Concentrating traffic also concentrates the cost of serving the subscribers. The report leaves authorization and cancellation details open.

[Brad Fitzpatrick’s 2013 OSCON talk on Google downloads, slides 13, 44, 48, 51–52 and 59](https://go.dev/talks/2013/oscon-dl.slide) describes access-controlled payloads and aligned chunks identified by blob reference and offset. He credits the redesigned service with handling download spikes. His [design account, “Comparison to memcached” and “Loading process”](https://github.com/golang/groupcache#comparison-to-memcached) assumes a stable value per key. A responsible peer combines concurrent local and remote loads. If reaching the peer fails, another process can load locally.

**Transfer.** Distinct range requests can share underlying immutable chunks. The public responses may still differ. The talk does not establish access-check ordering or isolate the effect of coordinated fills. The fallback explains why a preferred owner cannot guarantee one physical read across a partition.

### A reply that only one caller can use

[Fastly’s account of waiting lists and bypass markers](https://www.fastly.com/documentation/guides/concepts/cache/request-collapsing/#hit-for-pass) describes a difficult case. The origin reveals only on reply that a response is private to the initiating user. Queued requests must be reconsidered. Where the cache can retain a marker to bypass collapsing for that variant, readers can proceed independently in parallel. The marker shares a decision about future work without sharing the body.

Without a marker, a timeout or unusable result can leave readers forming another queue behind the next fetch. [Fastly’s queue analysis](https://www.fastly.com/documentation/guides/concepts/cache/request-collapsing/#long-queue-times-and-cascading-failures) explains how several sequential attempts can consume a single reader’s wait. In a hypothetical queue of ten requests served strictly one at a time at 200 ms each, the last waits two seconds for its own answer. Parallel release trades that delay for a burst at the origin.

**How does sharing resume?** [Varnish 5.0’s design notes](https://www.varnish.org/docs/whats-new/changes-5.0/) describe how a bypass marker could also prevent later cacheable replies from being stored. The revised policy lets subsequent requests skip the queue and lets the next suitable reply repopulate the cache. [The 5.1 notes](https://www.varnish.org/docs/whats-new/changes-5.1/) explain the price. Fetching a complete replacement can cost much more than checking whether a large object changed. The designers restored the option to preserve conditional requests for that case.

[Stephen Crim, Fastly, 2025](https://www.fastly.com/blog/request-collapsing-demystified) shows customer traffic where even many unusable results can be ordinary relative to volume. He treats a high proportion as a reason to investigate serialization. [Squid’s maintainers](https://www.squid-cache.org/Doc/config/collapsed_forwarding/) caution against speculative waits when the proxy frequently has to forward the requests separately. The trade depends on how often the origin confirms the proxy’s prediction and the cost of a failed prediction. When privacy is predictable, separate those reads before they queue.

### A reply that is safe to start early

[Jon Levine, Cloudflare, 2019](https://blog.cloudflare.com/introducing-concurrent-streaming-acceleration/) describes how the first viewer could stream while other viewers waited for a whole segment. Cloudflare let multiple clients read the file as one fetch wrote it. For **one video customer**, p99 cache-lock wait fell from **1.5 seconds to nearly zero**. Levine extends this to playback latency. The reported metric directly measures one component of time to first byte.

[Fastly’s streaming description](https://www.fastly.com/documentation/guides/concepts/cache/request-collapsing/#streaming-miss) distinguishes existing listeners from late arrivals. While the partial object is fresh, new listeners can receive the buffered prefix and then live bytes. Once it expires, current listeners can continue while another fetch starts for newcomers.

**Transfer.** Streaming moves the reuse decision before completion. It works only if a recipient may see the prefix and can handle interruption. A service that must verify a whole document before disclosure cannot retract bytes already delivered. Give slow recipients bounded, independent buffers or detach them before they stall everyone else.

## One failure, many retries

**Hypothetical failure.** Consider 100 simultaneous callers. Assume each origin attempt independently fails with probability 1%, regardless of load, and all callers wait through completion. With separate attempts the expected failure count is one and its variance is 0.99. With a single attempt either zero or 100 callers fail. The expected count is still one, but the variance is 99. In general a fixed group of size g multiplies the variance by g under these assumptions. In production, separate attempts can share a failing dependency and reducing load can change the probability itself.

**Illustrative recovery paths.** The arrows show possible decisions after that shared failure. They describe the reference model.

```text
                         One origin timeout
                                 │
             ┌───────────────────┴────────────────────┐
             ▼                                        ▼
    All 100 callers retry                   One group owner checks
    after the same delay                    remaining time and capacity
             │                                        │
             ▼                              ┌─────────┴─────────┐
    A burst reaches replicas                ▼                   ▼
    Some regroup, others bypass       One budgeted retry   End the wait
             │                        for live waiters     or use an allowed
             ▼                                             older copy
    More pressure on the origin
```

In *Site Reliability Engineering* (1st ed., 2016), [Alejandro Forero Cuervo, ch. 21, “Handling Overload”](https://sre.google/sre-book/handling-overload/) describes immediate, budgeted retries after an isolated overloaded task rejects a request. Another task is likely to have capacity. [Ulrich, ch. 22, “Addressing Cascading Failures”](https://sre.google/sre-book/addressing-cascading-failures/) advocates randomized backoff to avoid synchronized retry waves. Both limit attempts and avoid retrying at multiple layers. A key pinned to the same overloaded owner weakens the case for immediate retry.

There is even a case for deliberate duplication. [Jeffrey Dean and Luiz André Barroso, *The Tail at Scale*, 2013, p. 77](https://barroso.org/publications/TheTailAtScale.pdf#page=4) report a benchmark in which delayed duplicate requests to replicas reduced p99.9 time to retrieve all 1,000 values from 1,800 to 74 ms at 2% more requests. Fitzpatrick wants to suppress redundant loads on a hot resource. Dean and Barroso spend spare capacity to escape interference on one path. The latter requires an alternative that can answer correctly and is unlikely to suffer the same delay.

**Progress in the reference model.** Give one layer responsibility for any repeat attempt on behalf of the group. Count it against remaining time and aggregate capacity. Spread independent retries over time. Release callers whose budgets expire. A continuing stream of invalidations must eventually lead to an authoritative read within budget or an explicit failure.

Bound active keys, origin attempts, waiters per key and total retained bytes separately. Reserve capacity for unrelated work. If the owner disappears, a caller must be able to stop waiting without a notification from it. A replacement must have its own identity and publication rights. Local deadlines bound waiting only if the coordinator can still run its expiry decisions. Reclaiming origin capacity also requires the origin to terminate or enforce its own limits. Successful service requires a reachable qualifying source and enough time and capacity to finish.

## When is a simpler design enough?

**What if a usable copy already exists?** [Andrea Vattani, Flavio Chierichetti and Keegan Lowenstein, *Optimal Probabilistic Cache Stampede Prevention*, 2015, §§1–2](https://www.vldb.org/pvldb/vol8/p886-vattani.pdf) let requests independently trigger recomputation with increasing probability as expiry approaches. This trades some early work and possible duplicates for less coordination. It can start while the old copy is still fresh. It gives no guarantee that a request arrives in time.

[Mark Nottingham’s proxy analysis](https://mnot.net/blog/2009/cache-win) distinguishes collapsing a cold miss from refreshing a stale copy. [RFC 5861, §§3–4](https://www.rfc-editor.org/rfc/rfc5861.html#section-3) permits bounded reuse during revalidation or on error where authorized. That option needs permission to serve older data. Early refresh alone does not. After a cold start or a hard invalidation, neither technique supplies the missing copy. Coalescing can still combine the demand for it.

| Workload evidence | Smallest useful choice | Cost that remains |
| --- | --- | --- |
| Rare overlap, cheap reads, highly personal answers or strict per-request observation | Independent reads under a concurrency limit with bounded waiting or rejection | Every admitted request spends origin capacity. |
| Repetition mostly after completion and acceptable reuse over time | Ordinary caching | Freshness, invalidation and simultaneous cold misses. |
| Expensive, eligible overlap within a replica | Local coalescing, with a cache only if later reuse matters | Other replicas can repeat the work. One slow attempt affects a whole group. |
| Material duplicate work remains across replicas | Route matching work to a common owner or add a shared coordination tier | Extra communication, concentrated load, owner failure and recovery. A lock alone gives waiters no answer. |

**Unresolved for a new workload.** The reports establish no universal threshold. Compare against bounded independent reads at the same offered arrival times and capacity. Break down overlap by eligible key and replica. Count actual origin attempts including fallback, useful deliveries, waits, departures, rejections and caller latency percentiles. Repeat with a hot burst, distinct keys, a stalled origin and an unshareable reply. Verify the write race with the invalidation delayed and with the old reply arriving after a replacement. A saving is useful only if recipients still get permitted answers within their budgets and unrelated work can progress.
