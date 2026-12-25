# Distributed lock

Architectural study · 16 December 2026 · [Pattern catalog](../README.md)

**Can a resource reject a stale owner after lease expiry?** Only after durably storing a newer grant and checking every write against it; coordinator expiry notifies no resource, so delayed writes can overwrite successors. [Kleppmann (2016)](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html#what-are-you-using-that-lock-for) separates **efficiency** (avoiding duplicate catalog builds) from **correctness** (preventing obsolete editions replacing corrected ones), requiring resource-side checks. Scenarios are hypothetical; citations describe their own systems.

## Roles and handoff

Publishers A, B build immutable editions; Catalog R owns one live pointer/market ([Kleppmann *DDIA* 2017 ch. 8 pp. 293–295, figs. 8-4–8-5](https://www.oreilly.com/library/view/designing-data-intensive-applications/9781491903063/ch08.html)):

* **Coordinator C:** serializes acquire/renew/release/expire per market; assigns strictly increasing *fencing tokens* (incl. same-owner reacquire); only matching live grants renew/release (A’s late release cannot free B).
* **Publishers:** attach original token to every write (queues/retries preserve it—never re-stamp); halt new work if renewal fails; cannot recall sent requests.
* **Catalog R:** stores live pointer + max accepted token/market; rejects lower tokens; commits pointer + new max atomically/durably.

**Trace:** Clean handoff drains/releases `41` before B gets `42`. Delayed write: A gets `41` → commits `Spring` (`41`) → sends `Summer` (`41`) while valid (or pauses post-check) → C expires `41`, grants B `42` → B commits `Corrected Summer` (`42`) → delayed `Summer` (`41`) rejected by R (without R’s check it overwrites B; later checks still leave transit delay). **Reversed last two deliveries:** `Summer` (`41`) hits R after C grants `42` before R sees `42`; R still holds `41` and accepts `Summer`, indistinguishable from A renewing without B.

## Three different promises

| Promise | Decisive event | Still possible |
| --- | --- | --- |
| One current grant | C ends `41` before `42`. | A, B overlap; delayed writes arrive later. |
| No stale write post-fence | R durably stores `42` (alone or with write). | `42` writes repeat, reorder, or read stale data. |
| No write post-expiry | R checks validity at commit without successor. | Unverifiable validity blocks writes. |

* **Linearizability ([Herlihy & Wing 1990](https://www.cs.columbia.edu/~wing/publications/HerlihyWing90.pdf)):** Linearizable C and R still split check and write—B fits between them (and inside R if check/apply aren't atomic).
* **Soundness:** Assumes crash/pause only (no forgery), monotonic un-reused per-market tokens, single authoritative commit order across paths/failovers; fails on forgery, cross-market reuse, bypasses, or replicas forgetting `42`.
* **Expiry as deadline:** Needs one authority serializing expiry + writes, or R enforcing a trusted deadline with clock-drift margin + no early reassignment (or revocation); isolated R cannot promise current ownership and continued writes if only C mutates leases.

## Can two correctly fenced writes lose a change?

Yes—when publishers edit live editions (preserving unrelated edits) and R fences writes only:

| Step | Action | R state |
| --- | --- | --- |
| 1 | A removes discontinued item; write delayed. | Spring, `41` |
| 2 | B gets `42`, reads Spring to fix price. | Spring, `41` |
| 3 | Delayed `41` commits. | Summer (item gone), `41` |
| 4 | B writes price fix (`42`) from step 2; accepted. | Fixed price, **item restored**, `42` |

Fixes: (1) **Fence before reading**—B durably installs `42` at R (pointer unchanged), then reads authoritative state at/after barrier (no stale replicas; resolve lost barrier replies first); (2) **[Check revision on publish](optimistic-locking.md#what-makes-the-check-trustworthy)**—B passes expected rev (`Spring`) for atomic CAS; step 4 fails, B rereads `Summer`. Per-write fences still expose **partial multi-market updates** on mid-batch lease loss (needs per-resource confirmation + reconciliation, not atomicity). Within one grant, pair expected revisions against reordering and [request idempotency](request-idempotency.md) against duplicate retries; higher tokens prove no source freshness.

* **Model & Jepsen:** [Hochstein (FizzBee 2025)](https://surfingcomplexity.blog/2025/03/03/locks-leases-fencing-tokens-fizzbee/) admits lower then higher tokens while process 1 remains in critical section (entry guard vs. per-commit check; execution overlaps while commits serialize). [Jepsen etcd 3.4.3 (§§3.2, 4.1)](https://jepsen.io/analyses/etcd-3.4.3) (5 processes, 2 s leases, 5 s pauses, ~1 s external in-memory set RMW) lost **~18%** acknowledged updates; one etcd tx checking lock + updating set kept isolation. [etcd’s response](https://etcd.io/blog/2020/jepsen-343-results/) flagged a queued-waiter lease-loss bug, but fixing it leaves delayed writes open (no prod rate or Redlock metric).

## Partitions, leases, and consensus

Explicit-release locks stall on crash; **leases** reclaim on silence, though C cannot tell crash/pause/partition apart (shorter leases speed recovery, falsely evict slow workers). [Gray & Cheriton (SOSP 1989 §2](https://web.stanford.edu/class/archive/cs/cs240/cs240.1076/readings/89-leases.pdf#page=2), [§5)](https://web.stanford.edu/class/archive/cs/cs240/cs240.1076/readings/89-leases.pdf#page=7): file server delays conflicting writes until caches consent or leases expire under bounded clock drift; here C controls only the next grant while R gets delayed packets post-expiry. [FLP (1985)](https://groups.csail.mit.edu/tds/papers/Lynch/jacm85.pdf): async consensus may not terminate with one crash (delayed writes need no agreement failure); [DLS (1988)](https://groups.csail.mit.edu/tds/papers/Lynch/jacm88.pdf): partial synchrony restores progress. [Raft (§§2, 5](https://raft.github.io/raft.pdf#page=2), [§5.6)](https://raft.github.io/raft.pdf#page=10) preserves grant order via fixed membership, intersecting majorities, durable votes/logs, progressing during stable majorities; leases still need timing bounds for client exclusivity.

| Partition | Continues | Blocked / caveat |
| --- | --- | --- |
| A loses C & R | B takes over reaching both. | Queued A writes commit unless checked at commit (incl. reconnect). |
| A loses C, keeps R; B reaches both | Post-expiry, B gets/installs `42`. | Delayed A writes pass until R stores `>41`; A cannot renew. |
| C splits majority/minority | Majority commits takeover. | Minority issues nothing; no majority halts grants. |
| B reaches C, not R | B gets lease, builds edition. | Cannot fence/publish; R’s replication rules apply. |

Repeated expiries starve slow workers; [Brooker](https://aws.amazon.com/builders-library/leader-election-in-distributed-systems/) warns separate heartbeats renew wedged workers indefinitely.

## Redlock debate

[Kleppmann (2016)](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html#using-time-to-solve-consensus) vs. [Sanfilippo](https://antirez.com/news/101) debated expiring grants across independent servers with no shared log (neither measured rates):

* **Clock jump / restart:** [Kleppmann](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html#breaking-redlock-with-bad-timings)—C1 holds {1,2,3}, node 3 expires early, {3,4,5} grant C2 while C1 assumes validity, breaking bounded elapsed-time drift (wall clocks may differ); unpersisted restarts forgetting grants before TTL match this.
* **Pause & Lampson:** [Sanfilippo](https://antirez.com/news/101) re-checks monotonic elapsed time post-replies (catches acquisition pauses), yet remaining validity minus drift must cover post-sample pauses, queues, transit, commit ([Redis async](https://redis.io/docs/latest/develop/clients/patterns/distributed-locks/#is-the-algorithm-asynchronous), [consistency](https://redis.io/docs/latest/develop/clients/patterns/distributed-locks/#disclaimer-about-consistency) warn on clock shifts, advise fencing). [Lampson (1996 §2.2)](https://bwlampson.site/58-Consensus/Acrobat.pdf#page=3): writes must fail or precede post-expiry ops; giving up proves neither.
* **Marker vs. token:** [Sanfilippo](https://news.ycombinator.com/item?id=11066360) writes a unique marker at R, reads, CAS-writes on match; [Kleppmann](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html#making-the-lock-safe-with-fencing) orders grants monotonically. Pausing *before* unconditional marker write lets A overwrite B’s marker, read fresh state, and write (valid data, broken exclusion). Equality works only if R owns the authoritative marker and old owners cannot reinstall; post-grant counters also fail if paused A draws `> B`.

## Production systems

| System & source | Observed mechanism / metric | Boundary / limit |
| --- | --- | --- |
| **Chubby & Bigtable** ([Burrows OSDI 2006 §§1–2.2](https://static.usenix.org/events/osdi06/tech/full_papers/burrows/burrows.pdf#page=1), [§2.3](https://static.usenix.org/events/osdi06/tech/full_papers/burrows/burrows.pdf#page=4), [§§2.4,2.6](https://static.usenix.org/events/osdi06/tech/full_papers/burrows/burrows.pdf#page=5), [§§2.8–2.9](https://static.usenix.org/events/osdi06/tech/full_papers/burrows/burrows.pdf#page=7); [Bigtable §5.2](https://static.usenix.org/events/osdi06/tech/chang/chang_html/#section:tabletassignment), [§4](https://static.usenix.org/events/osdi06/tech/chang/chang_html/#section:infrastructure)) | Master + session leases (clock bound, cache off if uncertain, elections extend sessions); advisory locks bump gen free→held; *sequencer* (name/mode/gen) checked vs. cache/max; *lock-delay* delays failure reacquire (not release). Bigtable acquires+deletes unique server file pre-reassign; 14 clusters/11 cells: **0.0047%** server-hrs unavailable. | No durable per-write max proof; observed-max matches R’s gap; finite lock-delay expires; membership ≠ write fence; 0.0047% = availability, not stale writes. |
| **Paxos Made Live** ([Chandra et al. 2007 §5.3](https://www.read.seas.harvard.edu/~kohler/class/08w-dsi/chandra07paxos.pdf#page=7), [§5.6](https://www.read.seas.harvard.edu/~kohler/class/08w-dsi/chandra07paxos.pdf#page=9), [nonvoter](https://www.read.seas.harvard.edu/~kohler/class/08w-dsi/chandra07paxos.pdf#page=6), [§7](https://www.read.seas.harvard.edu/~kohler/class/08w-dsi/chandra07paxos.pdf#page=12)) | Re-elected master’s DB op bypassed ID check → DB stores mastership epoch, checks atomically with op. Snapshot rollback lost **15 h**; damaged replicas rebuilt as **nonvoters**. | Equality works because DB owns term (internal only); unclear if 15 h rollback hit external tokens. |
| **HDFS 3.4.2 QJM & Uber** ([Comp](https://hadoop.apache.org/docs/r3.4.2/hadoop-project-dist/hadoop-hdfs/HDFSHighAvailabilityWithQJM.html#Components), [Arch](https://hadoop.apache.org/docs/r3.4.2/hadoop-project-dist/hadoop-hdfs/HDFSHighAvailabilityWithQJM.html#Architecture), [Cfg](https://hadoop.apache.org/docs/r3.4.2/hadoop-project-dist/hadoop-hdfs/HDFSHighAvailabilityWithQJM.html#Configuration_details); [Lipcon 2012 §§2.2–2.5](https://issues.apache.org/jira/secure/attachment/12547598/qjournal-design.pdf#page=5); [Uber 2023](https://www.uber.com/us/en/blog/hadoop-namenode-container/)) | Standby catches up; journal enforces own epoch (reads majority max, proposes higher, majority persists promise, replicas reject lower; recovers unfinished segment first). Uber ran QJM; lagging observers errored during migration. | Election authorizes no append; lagging minority may accept old edits, write majorities reject; former-active stale reads warned; Uber omits release, observer ≠ fence defeat. |
| **MemoryDB** ([Taleb et al. 2024 §4.1](https://cdn.amazon.science/e0/1b/ba6c28034babbc1b18f54aa8102e/amazon-memorydb-a-fast-and-durable-memory-first-cloud-database.pdf#page=4); [Brooker 2024](https://brooker.co.za/blog/2024/04/25/memorydb.html)) | Appends name predecessor; leadership appends entry (lagging contenders catch up); logged renewals; peers wait > lease; unrenewed leader halts at expiry for local reads. Brooker notes chaining limits pipelining, sketches designated-writer journal. | Local reads rely on timing/demotion beyond log order; Brooker’s check is essay alternative; value = pipelining or lease-backed local reads. |
| **CephFS** ([eviction](https://docs.ceph.com/en/latest/cephfs/eviction/#background-blocklisting-and-osd-epoch-barrier)) | MDS evicts client; OSD map records blocklist epoch; successor needs map ≥ eviction; restarting MDS needs latest map (volatile barrier). | Storage enforces revocation directly, ordering B after eviction (like fence-before-read). |
| **Google Cron** ([SRE 2016 ch. 24: leader](https://sre.google/sre-book/distributed-periodic-scheduling/#the-leader), [partial](https://sre.google/sre-book/distributed-periodic-scheduling/#resolving-partial-failures)) | Leader Paxos-logs start, calls scheduler, logs completion; deposed leader stops; successor resolves start-only via safe replay or lookup (job + time; real lookup richer). | Scheduler epoch unspecified; blocking future A calls leaves B reconciling A’s last pre-takeover call. |

## Restores, identity, and retention

[Brooker A7 (2026-11-30)](https://brooker.co.za/blog/2026/11/30/correctness.html) retains lock records while any session/resource relies on a fence; his [fork-identity bug (2026-12-08)](https://brooker.co.za/blog/2026/12/08/incorrectness.html) gave forked processes identical owner IDs (no prod incident). Idle eviction of R’s max token admits delayed `41` like a restore—retain fences while old commands can arrive, or retire scope ID.

| Lost state | First unsafe / blocked action | Resume condition |
| --- | --- | --- |
| C loses grants; R holds `42` | Low grants fail; reusing `42` conflates owners; `43` fails if `50` in flight. | Isolate old C; fence above all issued grants, or switch recipients to new authority ID rejecting old. |
| R restores pre-`42`; C intact | `41` passes; reinstalling `42` restores neither edition nor commit status. | Keep offline; recover pointer, fence, outcomes from history; reconcile; install fresh fence. |
| Both uncertain / delete+recreate | Old writes look like first writes to recreated name. | Mint fresh scope ID, reject old everywhere, rebuild from evidence; block disputed state if lost. |

Waiting out leases retires timed rights under [Gray & Cheriton](https://web.stanford.edu/class/archive/cs/cs240/cs240.1076/readings/89-leases.pdf#page=2), never unbounded queues; exclude returning stale writable replicas.

## How to test the handoff

Inspect R’s durable history (incl. post-failover); worker errors prove nothing:

1. Commit `41`, hold second `41`, install `42`, deliver held `41` → first persists until B writes, held `41` fails, valid `42` commits.
2. Deliver A’s removal just before B’s read, then just after → if accepted, B sees it or fails rev check and retries; if B fenced first, A fails. Check final items both runs.
3. Drop reply to installing `42`, fail over R → B resolves status first; if committed, replay `41` on promoted replica (reject); repeat post-idle cleanup.
4. For expiry-time promises, expire `41` **without successor** and deliver held `41` (max-only R fails).

## When to leave the lock out

[Brooker](https://aws.amazon.com/builders-library/leader-election-in-distributed-systems/) assigns work via leases while databases enforce correctness across overlapping leaders:

| Requirement | Smallest mechanism | Failure cost |
| --- | --- | --- |
| Identical immutable edition | Tolerate dupes; best-effort lease only if compute warrants. | Builders run without C. |
| No lost updates since read | Atomic expected-rev CAS at R ([RFC 9110 §13.1.1](https://www.rfc-editor.org/rfc/rfc9110.html#section-13.1.1)); recompute on conflict. | Needs authoritative R; former owner with fresh rev succeeds. |
| Designated owner post-handoff | Local tenure check if R owns both; else ordered grants + confirmed fence per effect owner. | Waits on all authorities; consensus raises C availability. |

**Unfenced / immovable effects:** Move effects off blind stores (write immutable editions there; flip pointer in cooperating catalog—readers follow pointer, old writers cannot mutate chosen edition; token-checking proxy forwarding unconditional writes keeps last-hop race). Irreversible immovable effects require proving old path disabled and in-flight work finished/blocked—else wait or accept overlap (dedup allows conflicting distinct commands). **Check:** does every write path enforce the same rule, and does exclusion start at expiry, confirmed handoff, or only guard stale data (if editions simply cannot regress, compare source revisions at publish)?
