# Cache-aside under invalidation races and cache loss

[Pattern catalog](../README.md) · [Cache policy](../../../internal/platform/cache/README.md) · [Catalog service](../../../services/catalog/README.md)

**Architectural study · 16 December 2026**

**A successful delete alone gives the next reader no finite freshness bound.** Losing the cache leaves committed data intact, but it can remove the evidence needed to trust a read and the capacity needed to serve it.

## What a hit can promise

Imagine a popular product page. Many service replicas repeatedly assemble the same description from several expensive reads. A shared cache lets one request pay that cost for many readers. Demand determines which results occupy space. The saving depends on reuse before the next change, expiry or eviction. A high read count helps little when each caller needs a different answer. [Matt Brinkley and Jas Chhabra, *Caching challenges and strategies*, Amazon Builders’ Library, 2019, pp. 2–4](https://d1.awsstatic.com/builderslibrary/pdfs/caching-challenges-and-strategies.pdf#page=2).

**Reference model.** The store owns committed state and orders changes to each key. The writer identifies affected results. An invalidator communicates changes after commit. The cache holds disposable copies. The service handling a read checks access, decides whether the copy qualifies and controls fallback. Readers may share a result only when the tenant, visibility, representation and other inputs allow it.

| Caller’s requirement | What can justify a successful answer | If the cache disappears |
| --- | --- | --- |
| A previously committed value | A faithful copy of one committed snapshot, including confirmed absence | A new store read can supply one. |
| At most a stated delay | Evidence of how recent a commit the result is guaranteed to include | Use a source that meets the same bound. |
| Read-your-writes or monotonic reads | An answer at least as new as the session requires | Retain the required revision outside the cache and enforce it on fallback. |
| The latest value in real-time order | A linearizable read or equivalent coordination with the owner during this request | Bypass works only if the selected read path supplies that guarantee. |
| Service at full traffic | Enough capacity for the work that reaches the store | The store must handle uncached demand or the service must reduce that demand. |

These are deductions for the model. Plain cache-aside can supply the first row under its stated assumption. **Refusing a read** when evidence is missing costs availability. **Returning an older answer as current** breaks the read guarantee. A healthy but lagging replica can do the latter even with the cache completely bypassed.

## One key, two readers and a successful delete

Normally a usable hit ends the read. On a miss, the reader gets a committed answer from the store, offers it to the cache and returns it. A failed fill need not prevent a valid response. After a write commits, deletion makes room for a fresh load. Deleting before commit would let a reader reload the still-current old state.

**Hypothetical sequence.** Time runs down. The route from the store to the invalidator is one possible design. The revisions, timing and interleaving are illustrative. Assume the writer reports success before B starts.

```text
Reader A         Reader B           Cache         Invalidator       Authority         Writer
    |------------ lookup ------------>|                |                |                |
    |<------------ miss --------------|                |                |                |
    |------------------------------ read ------------------------------>|                |
    |<--------------------------- value v7 -----------------------------|                |
  pause              |                |                |                |                |
    |                |                |                |                |<--- update ----|
    |                |                |                |                |-- commit v8 -->|
    |                |                |                |<--- key k -----|                |
    |                |                |<--- delete ----|                |                |
  resume             |                |                |                |                |
    |---------- install v7 ---------->|                |                |                |
    |                |---- lookup --->|                |                |                |
    |                |<--- hit v7 ----|                |                |                |
```

The delete reached an empty cache. It left no evidence that revision 7 was obsolete. Even a rule allowing fills only into empty slots admits A’s value. Every message arrived. Each component could have executed its own operations atomically. No component ordered the store read and the later cache fill as a single operation.

A’s read overlapped the write and could legitimately return revision 7. **B’s read exposes the violation.** Linearizability places each operation at one point between invocation and response, respecting real-time order. B must see at least revision 8. This follows from [Maurice Herlihy and Jeannette Wing, *Linearizability*, 1990, §§1–2](https://www.cs.columbia.edu/~wing/publications/HerlihyWing90.pdf) and [Martin Kleppmann, *Designing Data-Intensive Applications*, 1st ed., 2017, ch. 9, “Consistency and Consensus”](https://www.oreilly.com/library/view/designing-data-intensive-applications/9781491903063/ch09.html).

The identity of B matters for weaker promises. An unrelated B could be ordered before the write under [Leslie Lamport’s sequential consistency, 1979](https://lamport.azurewebsites.net/pubs/multi.pdf). If B is the writer’s next request, program order rules that out and read-your-writes fails. If B previously saw revision 8, going back to 7 breaks monotonic reads. Across keys, seeing a new listing while the product it depends on still appears absent can violate causal order. A minimum revision for the listing alone cannot protect that dependency. [Peter Bailis et al., *Bolt-on Causal Consistency*, SIGMOD 2013, §2](https://www.bailis.org/papers/bolton-sigmod2013.pdf#page=2).

### Presence, absence and uncertainty

| What A learned | What happens next | What can go wrong |
| --- | --- | --- |
| The item exists | The writer updates or deletes it | B sees an old value or the stale presence of a deleted item. |
| A store snapshot confirms absence | The writer creates the item | A late negative fill hides the creation, even from its creator. |
| The store times out or rejects the read | Any state is possible | Treating uncertainty as absence invents an answer that can outlive the outage. |

A cache miss means the cache has no usable answer. A cached absence says a particular lookup found nothing. Give it its own freshness limit and include creation in invalidation. An empty search result may need invalidation even though it contains no item identifiers.

[Haonan Lu et al., *Existential Consistency*, SOSP 2015, §5.3](https://sns.cs.princeton.edu/assets/papers/2015-sosp-lu.pdf) report missed invalidations of absent records and accidental caching of failures. [Brinkley and Chhabra, pp. 5–6](https://d1.awsstatic.com/builderslibrary/pdfs/caching-challenges-and-strategies.pdf#page=5) also use “negative caching” for deliberately remembering a failure and returning it **as an error** to suppress repeated work. One policy risks hiding a creation. The other can prolong a reported outage. Neither makes a timeout evidence of absence.

## Deriving a freshness bound

Suppose the write commits at second 1. A resumes at second 600 and installs revision 7 with a 30-second time to live (TTL). At second 629 the entry is 29 seconds old and misses a change committed 628 seconds ago. The pause can be arbitrarily long. Renewing the TTL on each hit could keep a popular stale answer alive indefinitely.

**Derivation for this model.** At the instant the service accepts a result, how far back could a missing commit lie? An unchanged description written last year can be perfectly current. Assume one ordered history and the following limits for every accepted copy, including negative answers.

| Interval | Required upper bound |
| --- | --- |
| Source lag **L** | At sampling, the source includes every commit through the sampling time minus L. |
| Fill delay **F** | At most F elapses from sampling to installation, including pauses and retries. |
| Reuse **T** | The service accepts the answer at most T after installation, including transit from the cache. Hits cannot renew this deadline. |

The sample is at most **F + T** old at acceptance. The source could already be **L** behind at sampling. Thus the answer reflects every commit older than **L + F + T**. Account for clock uncertainty in those limits. A guarantee at client receipt must also cover the remaining delivery delay. Linearizability alone allows a write concurrent with the read to finish before the reply arrives.

Alternatively, carry the time through which the source certifies completeness and check age against that time at every hop. An overlong pause now causes rejection. Copying an entry to another tier or failing to refresh it cannot renew the evidence. A soft expiry can trigger refresh earlier. At hard expiry obtain a qualifying answer or report unavailability.

## Who enforces the guarantee?

### At publication

Recording affected keys with the commit lets an invalidator replay changes after a crash. [Kleppmann’s argument for a durable change log](https://martin.kleppmann.com/2015/05/27/logs-for-data-infrastructure.html) addresses lost or reordered updates between stores. An invalidation stream can recover delivery and still leave A’s race open because a reader also writes the cache.

A cache can give A permission to fill on a miss, revoke it on delete and check it atomically at installation. A’s late fill then fails. A new reader can still obtain fresh permission and fetch revision 7 from a lagging store replica. Revocation also cannot recall a response in flight.

Another option is to keep a marker saying that revision 8 supersedes earlier copies, even while the value is absent. The cache compares each proposed fill against the marker atomically. Evicting the marker or letting it expire while revision 7 can still arrive reopens the race. A comparison against just the value currently in the cache fails on the empty slot in the diagram.

### At read time

* **Protect a session.** Carry the highest acknowledged write revision for read-your-writes and the highest observed revision for monotonic reads. Enforce the higher minimum on every path. Wait within budget, choose a sufficiently current source or decline the read. Seeing revision 8 still says nothing about an unrelated revision 9. This specializes [Douglas Terry et al., *Session Guarantees for Weakly Consistent Replicated Data*, 1994, §§3–4 and 6](https://www.cs.cornell.edu/courses/cs734/2000FA/cached%20papers/SessionGuaranteesPDIS_1.html) and [Kleppmann, 1st ed., ch. 5, “Replication”](https://www.oreilly.com/library/view/designing-data-intensive-applications/9781491903063/ch05.html) to one ordered key.
* **Bound change visibility.** Suppose every serving replica advances a minimum acceptable revision within **D** seconds of each commit. Readers enforce that minimum at acceptance. Replicas unable to establish that they are caught up through D seconds ago stop serving unchecked copies. No change older than D can then be missing. The minimum must survive eviction, out-of-order notices and deletion followed by recreation, or be recovered before use. Absence needs a deletion revision or a sufficiently recent snapshot.
* **Validate a specific payload.** Ask the authority during the read whether a cached revision is current, or ask which immutable revision to fetch. A linearizable check can order this read if the payload belongs exactly to that revision, covers all dependencies and identifiers are never reused. If it is missing, fetch that exact revision or repeat the check. Caching the current revision pointer recreates the original problem.

**Progress requires repair.** Once writes stop, sources must catch up and old fills must finish or lose permission. Every remaining stale copy must expire, be invalidated or be revalidated for convergence. One missed repair can leave a stale hit indefinitely. A reader waiting for a minimum also needs capacity at a qualifying source before its deadline.

## What changes when the cache owns the load?

With **cache-aside**, the application coordinates misses and can bypass a failed cache. With **read-through**, the cache loads missing values. With synchronous **write-through**, an intermediary updates the cache on the write path and waits for the store before acknowledging success. [Oracle illustrates these paths in *Developing Applications with Oracle Coherence*, 15.1.1, ch. 15, figures 15-1 and 15-2](https://docs.oracle.com/en/middleware/standalone/coherence/15.1.1/develop-applications/caching-data-sources.html).

Moving that responsibility can centralize ordering and coalescing. It also puts the intermediary on the critical path. A direct writer that skips it still needs to signal changes. If the store commits and the intermediary fails before publication, reconcile the outcome with the owner and repair or bypass uncertain copies. A successful item update can also leave derived results stale, as [AWS documents for independent item and query caches](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/DAX.consistency.html).

## Production evidence

### Facebook memcache and the cost of a miss

[Rajesh Nishtala et al., *Scaling Memcache at Facebook*, NSDI 2013, §2](https://www.usenix.org/system/files/conference/nsdi13/nsdi13-final170_update.pdf#page=2) describe demand-filled copies in front of heterogeneous stores. Their multi-cluster design extends the single cache in the diagram.

* **Invalidation.** Writers deleted locally for speed. Log consumers extracted affected keys from commits and broadcast replayable deletes. In replica regions, local replication triggered deletes to avoid invalidating ahead of the database update. [§4.1, figure 6](https://www.usenix.org/system/files/conference/nsdi13/nsdi13-final170_update.pdf#page=6) and [§5](https://www.usenix.org/system/files/conference/nsdi13/nsdi13-final170_update.pdf#page=8).
* **Leases.** On a miss, the cache could grant a key-specific fill token. Deletion revoked it. Limiting token issuance made competitors wait and retry. Over one week for selected keys prone to simultaneous reloads, the authors report peak database demand of **17,000 queries/s without leases and 1,300 with leases**. [§3.2.1](https://www.usenix.org/system/files/conference/nsdi13/nsdi13-final170_update.pdf#page=4).
* **Recovery.** A spare pool absorbed isolated failures using short-lived copies without invalidations. Cluster outages prompted traffic diversion. Cold clusters borrowed warm copies. A brief hold after deletion rejected borrowed copies, sending readers to the database. A delayed warm-side delete could still let stale data through. [§3.3](https://www.usenix.org/system/files/conference/nsdi13/nsdi13-final170_update.pdf#page=5) and [§4.3](https://www.usenix.org/system/files/conference/nsdi13/nsdi13-final170_update.pdf#page=7).
* **Replica lag.** A writer outside the primary region set a local marker before the write. After local deletion, misses with a marker went to the primary until replication cleared it. Eviction or concurrent writes could remove the marker prematurely. [§5](https://www.usenix.org/system/files/conference/nsdi13/nsdi13-final170_update.pdf#page=8).

**What transfers.** Revocation would reject A’s late fill. Rate limiting reduces competing loads. The measured peaks establish neither a stale-read probability nor a fleet capacity bound. Losing a copy creates extra work. Losing the only warning that a replica may be stale changes which answers are safe.

The word *lease* can hide a different contract. In [Cary Gray and David Cheriton’s file cache protocol, SOSP 1989, §§2 and 5](https://web.stanford.edu/class/cs240/readings/leases.pdf), the server delays conflicting writes until holders consent or leases expire. Recovery must honor outstanding leases and clock drift must be bounded. Facebook’s token controls publication after a miss. Its writer can commit without waiting for cached readers.

### When a hit must become a miss

**Facebook’s graph store.** In TAO, write-through sent changes back along the writer’s access path. A cached update could arrive before regional storage caught up. Eviction followed by a local reload could then move a reader backwards. [Nathan Bronson et al., *TAO*, USENIX ATC 2013, §6.1](https://files.usenix.org/s3fs-public/cdn/atc13-bronson.pdf#page=7).

Routing changes and separate indexes weakened the assumption that a user’s requests always followed the same path. [Xiao Shi et al., *FlightTracker*, OSDI 2020, §§2–6 and 9](https://files.usenix.org/s3fs-public/cdn/osdi20-shi.pdf) describe tracking recent writes per user outside the data cache. Later reads carried a ticket identifying required writes. A cache holding an older revision fetched upstream. The design still depended on regional routing. Some reads could proceed without the guarantee on failure, and protection against extreme replication delays was incomplete at publication.

**Uber’s integrated cache.** [Eli Pozniansky and Preetham Narayanareddy, 2025](https://www.uber.com/us/en/blog/how-uber-serves-over-150-million-reads/) describe stale reads after writes and inserts. Conditional writes made it difficult to identify affected keys. The storage layer began returning the actual changed keys and commit timestamp so the query layer could publish invalidation markers alongside the existing log-driven path. Even when invalidation ran before the reply, a committed write could still return success if invalidation failed.

**Deduction.** A token held by A cannot tell B which writes B must see. A ticket can. A writer’s success alone cannot prove that every copy has caught up. Uber’s TTL discussion also distinguishes the duration of a stale entry from the gap between old and new row timestamps. The paused reader adds a third interval, the delay before that entry even reaches the cache.

### Why the version must describe the data

[Lu Pan, *Cache made consistent*, Meta, 2022](https://engineering.fb.com/2022/06/08/core-infra/cache-made-consistent/) reports a production bug. A fill read metadata before a transaction and its version afterwards. An invalidation then encountered an error. Cleanup discarded only entries with an older version, so the old metadata survived under the current version. Even a reader comparing revisions could accept it. A snapshot or equivalent validation must bind the data and its revision together.

## When all replicas miss

**Hypothetical load.** For R lookups per second with hit fraction H, the store normally sees R × (1 − H) reads per second. Losing the cache multiplies offered work by **1 / (1 − H)**. At 10,000 lookups/s and 99% hits, that is 100 rising to 10,000 store reads/s. This assumes one equally costly read per miss, no sharing, retries or refreshes and unchanged traffic. Actual admitted work depends on limits and fan-out.

A cold cache can accept fills. An unreachable cache cannot. A third failure is more subtle. Even after the cache becomes writable, overload can prevent the reads needed to refill it.

```text
   many misses  ──→  more backing reads  ──→  longer queues
       ↑                                           │
       └────  few completed fills  ←──  callers time out
```

This diagram models a feedback loop when the caller owns the fill. The original trigger can disappear while the loop sustains itself.

**Incident.** In [Laura Nolan’s account of Slack’s 22 February 2022 outage](https://slack.engineering/slacks-incident-on-2-22-22/), service discovery changes promoted empty spares. Rejoining nodes were flushed to avoid stale data. One missing group membership could trigger queries to every shard. Database timeouts prevented fills and stopping the rollout did not restore service. Slack restricted client startup, reduced the work per miss, used replicas for immutable membership data and gradually restored traffic as caches refilled.

**Controlled experiment.** [Lexiang Huang et al., *Metastable Failures in the Wild*, OSDI 2022, §5.3, figure 6](https://www.usenix.org/system/files/osdi22-huang-lexiang.pdf#page=13) removed popular keys. Some runs failed to recover within the hour observed. At comparable request rates their more skewed, higher-hit workload could recover more easily because relatively few keys needed warming. Its greater warm capacity also let it run at rates much further above cold capacity. A high hit rate alone cannot predict recovery.

**Different engineering priorities.** [Brinkley and Chhabra, pp. 4–6](https://d1.awsstatic.com/builderslibrary/pdfs/caching-challenges-and-strategies.pdf#page=4) value an independent fallback when an inline cache fails. [Bronson et al., *Metastable Failures in Distributed Systems*, HotOS 2021, §§2.2–3](https://sigops.org/s/conferences/hotos/2021/papers/hotos21-s11-bronson.pdf#page=3) argue that a read-through loader can finish a fill after the initiating client gives up. The former assumes an unavailable cache. The latter requires a reachable cache starved of completed fills. A service can also own bounded shared work independently of one waiter, provided it limits outstanding loads and rejects obsolete results.

### Who limits fallback?

In *Site Reliability Engineering* (1st ed., 2016), [Mike Ulrich, ch. 22, “Addressing Cascading Failures”](https://sre.google/sre-book/addressing-cascading-failures/) distinguishes a latency cache, whose service can carry expected traffic cold, from a capacity cache, whose service cannot. [Alejandro Forero Cuervo, ch. 21, “Handling Overload”](https://sre.google/sre-book/handling-overload/) describes client throttling and backend rejection by criticality. In the reference model, these controls need owners at three boundaries.

* **Readers** combine compatible simultaneous misses. With 20 replicas, [local coalescing](request-coalescing.md#a-worked-model) can still send 20 concurrent requests for one key. Even fleet-wide coalescing helps little across 10,000 distinct keys. Bound waiters and their deadlines.
* **The store owner** reserves capacity for writes and mandatory reads, sets safe limits on aggregate work and concurrency, and rejects excess demand. **Calling services** enforce shared or apportioned limits before fallback. Count direct reads, retries, refreshes and recovery work together. The controls must survive cache loss.
* **The service owner** sheds optional work or serves an explicitly permitted surviving copy. Complete cache loss removes that option. Allow useful fills to finish and increase traffic as successful fills recover. Reject pre-reset permissions. Before reusing a disconnected cache, replay missed changes or discard suspect entries.

## Evidence that would change the decision

A popular stale answer scores a hit every time. [Lu et al., §4.3, figure 10](https://sns.cs.princeton.edu/assets/papers/2015-sosp-lu.pdf#page=11) report that during delayed invalidations, about 10% of photo-comment requests could get different answers across replicas. The aggregate was much less sensitive. Replica disagreement alone does not identify which answer was stale.

[Pan describes Polaris](https://engineering.fb.com/2022/06/08/core-infra/cache-made-consistent/) probing replicas after invalidations and delaying expensive store checks until ambiguity persisted. An absent item could reflect an old negative entry or a newer deletion. Meta’s reported **99.99999999% of TAO cache writes consistent within five minutes** measures convergence by write. It supplies no worst-case guarantee for an individual read.

**Checks for a new workload.** These are proposed observations. The published systems establish no safe fallback rate or acceptable delay for another service.

| Exercise | Observation that matters |
| --- | --- |
| Pause A across the commit, then repeat with no concurrent write | B rejects an obsolete result when promised, and a valid fill succeeds in the control. Repeat with creation after absence. |
| Evict the version evidence and route a miss to a lagging replica | A protected session sees its required revision or explicit unavailability. A timeout never creates an absence. |
| Sample hits, including negative answers, by key popularity and operation | Compare against the relevant authoritative history for the read interval. A later write alone cannot prove an earlier answer stale. Budget verification traffic. |
| Lose the cache across replicas, then restore it under load | Check offered and admitted store work, successful fills, timeouts, rejections and write progress. Confirm recovery after the trigger ends. |

A description can tolerate a declared delay. A purchase needs an authoritative price or valid quote, a reservation needs an inventory decision, and a payment retry needs the durable outcome. Even a current read can race a later action. The owner must enforce the condition when making the decision.

Prefer direct reads when they already meet the objective, reuse is low or each answer needs current validation. If simultaneous duplicates account for most of the cost, sharing one in-flight read may suffice. [Bo Ingram describes Discord routing by channel to coalesce matching reads](https://discord.com/blog/how-discord-stores-trillions-of-messages). That saves overlapping work without keeping a reusable answer that needs later invalidation.
