# Distributed lock

Architectural study · 16 December 2026 · [Pattern catalog](../README.md)

**Can a resource reject a stale owner after a lease has expired?** Yes, once the resource has recorded a newer grant and checks every change against that record. Expiry at a separate coordinator sends no such information to the resource, so an old command can still succeed after a successor acquires the lock.

Imagine two publishers rebuilding a catalog. Building the same edition twice wastes capacity. Replacing a corrected edition with an obsolete one changes what customers see. A lock can reduce duplicate builds. Preventing the second failure takes a rule at the point where an edition becomes visible.

This distinction between **efficiency** and **correctness** comes from [Martin Kleppmann’s 2016 argument](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html#what-are-you-using-that-lock-for). The catalog, diagram and failure histories below are hypothetical. The production accounts describe their own systems.

## Who decides which edition is live?

Publishers A and B prepare immutable editions. Readers follow one pointer per market. Changing that pointer is the protected effect.

* **Coordinator C** owns the exclusive lease, its expiry and the last grant number for this market. It serializes acquisition, renewal, release and expiry. It assigns a strictly larger number with each new grant, including reacquisition by the same publisher. Only a matching live grant can renew or release. A late release from A cannot free B’s lock.
* **Publishers** keep a local view of the lease and attach its number, the *fencing token*, to every publication. Queues and retries must preserve the original token. Giving an old command the current worker’s token would make it look new. A publisher that cannot confirm renewal takes on no new work. It cannot recall requests already sent.
* **Catalog R** owns the live pointer and the highest grant it has accepted for this market. It rejects lower numbers. For an admissible publication it records the new maximum and changes the pointer in one durable, indivisible decision.

The sequence builds on [Kleppmann, *Designing Data-Intensive Applications*, 1st ed., 2017, ch. 8, “The Trouble with Distributed Systems,” pp. 293–295, figures 8-4 and 8-5](https://www.oreilly.com/library/view/designing-data-intensive-applications/9781491903063/ch08.html). The initial publication, names, numbers and separate lane for a delayed message are additions for this study. Other network hops are implicit.

```mermaid
sequenceDiagram
    participant A as Publisher A
    participant C as Coordinator C
    participant B as Publisher B
    participant N as In transit
    participant R as Catalog R
    A->>C: Acquire for one market
    C-->>A: Lease 41
    A->>R: Publish Spring with 41
    R->>R: Commit Spring and 41
    R-->>A: Published
    A->>N: Publish Summer with 41
    Note over A: A pauses<br/>No renewal
    C->>C: Expire lease 41
    B->>C: Acquire for the same market
    C-->>B: Lease 42
    Note over R: Still at 41
    B->>R: Publish Corrected Summer with 42
    R->>R: Commit Corrected Summer and 42
    R-->>B: Published
    N->>R: Deliver Summer with 41
    R-->>A: Reject older grant
```

**Normal operation.** A can publish Spring, renew and publish again under 41. On a clean handoff it waits for outstanding work to finish and releases 41. B acquires 42. A reader sees the change when R commits the new pointer.

**Delayed command.** In the diagram A sent Summer while entitled to do so. Without the check, R would replace B’s correction even if A never resumed. The same outcome is possible if A pauses just after its last successful lease check and sends on resumption. Moving that check closer to the send leaves the network delay intact.

**Reverse just the last two deliveries.** Deliver Summer after C grants 42 but before R learns of it. R still remembers 41, so it accepts Summer. Compare a run where A renewed and B never acquired. With only the stored maximum and the incoming command, R sees identical evidence in both runs. It cannot accept the valid command in one and reject the expired one in the other.

## Three different promises

| Promise | Where the decisive event happens | What can still happen afterwards |
| --- | --- | --- |
| One current grant | C ends 41 before granting 42. | A and B can both run. A’s messages can still arrive. |
| No write from an older grant after a newer fence | R durably records 42, either alone or with B’s first write. | A command under 42 can still repeat, arrive out of order or carry obsolete data. |
| No publication after the grant expires | R enforces validity at the instant it commits, even if nobody succeeds A. | If R cannot establish validity it must withhold the effect. |

[Maurice Herlihy and Jeannette Wing (1990)](https://www.cs.columbia.edu/~wing/publications/HerlihyWing90.pdf) define linearizability in terms of an operation taking effect at one instant between invocation and response. Even if C and R both have that property, a lease check at C and a later write at R remain two operations. B’s takeover can fit between them. The same gap exists inside R if it checks 41, lets 42 commit, then applies the previously approved write.

**Why the fence works.** Assume participants can pause or crash but cannot forge grants. C orders grants for one market without reusing numbers. All publication paths, including those used after failover, share one authoritative commit order at R. Once R records 42, every subsequent accepted change preserves or increases that maximum. Hence no later commit can carry 41, regardless of delay. This argument fails if an actor can invent a number, use another market’s grant, bypass the check or reach a writable replica that has forgotten 42.

**When expiry itself is the deadline.** A newer grant can arrive too late, or never come. Have one authority serialize expiry and publication, or let R enforce a trusted deadline at commit with a conservative allowance for clock uncertainty. The latter requires a promise against early reassignment while the deadline remains usable, or a separate revocation protocol. If C alone can renew, expire or revoke a lease and R cannot learn this in time, an isolated R cannot safely promise both current ownership and continued writes.

## Can two correctly fenced writes lose a change?

Yes. Extend the hypothetical catalog so each publisher edits the current edition. B must preserve A’s changes to unrelated products. R checks the grant only on publication.

| Step | What the publisher does | What R remembers |
| --- | --- | --- |
| 1 | A prepares an edition that removes a discontinued item. Its publication is delayed. | Spring, grant 41 |
| 2 | B acquires 42 from C and reads Spring to correct a price. | Spring, grant 41 |
| 3 | A’s publication arrives with 41. R accepts it. | Summer without the item, grant 41 |
| 4 | B publishes its price correction with 42 using the copy from step 2. R accepts it. | Corrected price, **discontinued item back**, grant 42 |

Both grant checks passed in order. The missing constraint is on **what B read**. There are two ways to preserve A’s accepted change.

* **Fence before reading.** B asks R to record 42 without moving the pointer. After durable confirmation B reads the authoritative state at or after that barrier. If A committed first, B sees the removal. If the barrier came first, R rejects A. A lost reply leaves B uncertain until it resolves the barrier at R. A stale replica cannot supply this read.
* **[Check the revision when publishing](optimistic-locking.md#what-makes-the-check-trustworthy).** B names the revision it read. R compares it atomically with the pointer change. Step 4 now fails because Spring has been replaced. B can read Summer and reapply the correction. This suffices when any publisher may make a valid edit.

A fence on each write also leaves a **partially completed operation** visible. If A publishes in one market and loses its lease before publishing in another, B must reconcile the two. A multi-resource handoff needs confirmation from each resource, and a rule for finishing or undoing partial changes. Neither the election nor the confirmations make the changes atomic.

**Model evidence.** [Lorin Hochstein’s 2025 FizzBee model](https://surfingcomplexity.blog/2025/03/03/locks-leases-fencing-tokens-fizzbee/) admits a lower token and then a higher one while the first process is still in its critical section. His check guards entry. The catalog checks each commit. These observations are compatible because the publishers can overlap in time even when R correctly orders their commits.

**Experimental evidence.** [Kyle Kingsbury’s Jepsen study of etcd 3.4.3, §§3.2 and 4.1](https://jepsen.io/analyses/etcd-3.4.3) used five processes, two-second leases and pauses every five seconds. Each process read an external in-memory set and wrote back its addition about a second later. The test lost roughly **18% of acknowledged updates**. In a separate variant, a single transaction that checked the lock key and wrote the set inside etcd preserved isolation in the tested histories.

The [etcd team’s response](https://etcd.io/blog/2020/jepsen-343-results/) also identifies a bug in that version. A waiter could lose its lease while queued and receive success without a fresh check. Fixing that check still leaves the delayed command in the diagram possible. The experiment gives neither a production loss rate nor a measurement of Redlock.

**Within one grant**, the same token can accompany several commands. An expected revision can prevent one edit from undoing a later one. A [stable operation identity and recorded outcome](request-idempotency.md) can prevent a retry from repeating an effect. A higher grant says nothing about the age of the publisher’s source data.

## What buys progress during a partition?

A lock held until explicit release can block all further publication when A crashes. A **lease** lets C reclaim ownership after a period without renewal. C cannot tell from silence whether A crashed, paused or lost only the path to C. A shorter lease reduces the wait after a crash and makes a slow but healthy publisher more likely to lose ownership.

In [Cary Gray and David Cheriton’s original lease protocol, SOSP 1989, §2](https://web.stanford.edu/class/archive/cs/cs240/cs240.1076/readings/89-leases.pdf#page=2), the file server delays a conflicting write until each cache holding a lease consents or its lease expires. The server itself controls the conflicting write. The cache must stop relying on its copy early enough, which requires [bounded clock drift, §5](https://web.stanford.edu/class/archive/cs/cs240/cs240.1076/readings/89-leases.pdf#page=7). In the catalog, C controls only the next grant. R can receive a write sent before A’s own conservative deadline long after that deadline passes.

**Safety and progress need different assumptions.** [Fischer, Lynch and Paterson (1985)](https://groups.csail.mit.edu/tds/papers/Lynch/jacm85.pdf) show that a deterministic consensus protocol in a fully asynchronous system can fail to terminate with even one possible crash. The result concerns agreement among replicas. The delayed command in our diagram needs no failure of agreement. In one of [Dwork, Lynch and Stockmeyer’s models of partial synchrony (1988)](https://groups.csail.mit.edu/tds/papers/Lynch/jacm88.pdf), bounds on delays and processing speeds hold after an unknown time. This permits progress once conditions stabilize.

**Consensus** lets several replicas maintain C’s grant history through failures. With fixed membership, intersecting majorities and durable voting and log state, [Raft, §§2 and 5](https://raft.github.io/raft.pdf#page=2) can preserve the order of committed grants despite arbitrary delays and crash recovery. [Election and progress, §5.6](https://raft.github.io/raft.pdf#page=10) need a reachable majority and periods stable enough to elect a leader and commit. A lease layered on that log still needs its own timing argument if clients rely on a minimum period of exclusivity.

| Partition in the catalog model | What can continue | What must wait |
| --- | --- | --- |
| A loses both C and R. | B can take over if it reaches both. | A cannot send new work through the partition, but a request already queued at R can still commit. R must check it at commit, including after reconnection. |
| A loses C but can reach R. B reaches both. | Once A’s lease expires, B can acquire and install 42. A’s delayed work can reach R throughout. | A cannot confirm renewal. R will reject 41 as stale only once it has recorded a higher number. |
| C splits into a majority and a minority. | The majority can commit a takeover once the lease rules permit. | The minority cannot issue an independent grant. Without a majority anywhere, new grants stop. |
| B reaches C but cannot reach R. | B can acquire the lease and prepare an edition. | B cannot confirm exclusion at R or publish there. If R is replicated, its own commit requirements still apply. |

These are deductions for a coordinator that commits renewals through consensus. A live majority at C gives no deadline for a particular publisher to succeed. Repeated expiries can starve a slow publisher. The opposite failure is also possible. [Marc Brooker describes](https://aws.amazon.com/builders-library/leader-election-in-distributed-systems/) how a separate heartbeat can keep renewing for a worker that stopped making progress, indefinitely excluding a replacement.

## Where the locking debate turns

In 2016 Kleppmann and Salvatore Sanfilippo debated Redlock, where a client seeks expiring grants from a majority of independent servers. Exclusion depends on the intervals overlapping. The servers share no agreed log of grants.

[Kleppmann asks whether safety survives arbitrary pauses, clock errors and message delays](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html#using-time-to-solve-consensus). [Sanfilippo’s reply, “Is Redlock safe?”](https://antirez.com/news/101) defends a model with bounded error in measuring elapsed time. The clocks can disagree about the date. Neither essay measures the frequency of these failures.

**Can two clients count the same server?** In [Kleppmann’s clock-jump example](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html#breaking-redlock-with-bad-timings), the first client holds servers 1, 2 and 3. Server 3 expires its grant early. Servers 3, 4 and 5 can now grant the second client a lock while the first still believes it has time. The jump violates Sanfilippo’s assumption. A restart that forgets a live grant has the same effect unless the server recovers it or stays out long enough.

**Where did the pause occur?** [Sanfilippo points out](https://antirez.com/news/101) that the client measures elapsed time again after collecting replies. If that clock advances reliably across a pause, an overlong acquisition fails the time check. This answers Kleppmann’s example of replies waiting during a pause. Both authors recognize the remaining danger after the last sample. For timing alone to protect publication, the remaining interval after acquisition and drift allowance must cover every pause, queue, transmission and the commit itself. The [published algorithm states the limited validity window](https://redis.io/docs/latest/develop/clients/patterns/distributed-locks/#is-the-algorithm-asynchronous) and its [consistency discussion](https://redis.io/docs/latest/develop/clients/patterns/distributed-locks/#disclaimer-about-consistency) recommends fencing and warns about clock shifts.

[Butler Lampson, *How to Build a Highly Available System Using Consensus*, 1996, §2.2](https://bwlampson.site/58-Consensus/Acrobat.pdf#page=3) gives a precise test for a timed design. A write must either fail or precede any operation that starts after expiry. A caller that stops waiting has established neither outcome. Even a perfect elapsed-time measurement during acquisition leaves that obligation at the resource.

**Does a unique random value suffice?** [Sanfilippo clarifies his proposal](https://news.ycombinator.com/item?id=11066360). A places its unique marker at R, reads the data, then writes only if the marker still matches. If B replaces that marker between A’s read and write, the atomic comparison blocks A. [Kleppmann’s increasing token](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html#making-the-lock-safe-with-fencing) also orders the grants.

**Deduction.** Move A’s pause before it installs its marker. B installs its own and publishes. If marker replacement is unconditional, A can now install the older marker, read fresh state and publish. That can be a valid sequence of data updates while violating exclusion of the old owner. Equality suffices if R already knows the authoritative current marker and old owners cannot reinstall theirs. Likewise, a counter obtained independently *after* grant is unsafe if a paused A can obtain a larger number than B. The order must come from the decision it represents.

## What production systems actually did

### Chubby and its clients

In [*The Chubby lock service for loosely-coupled distributed systems*, OSDI 2006, §§1–2.2](https://static.usenix.org/events/osdi06/tech/full_papers/burrows/burrows.pdf#page=1), Mike Burrows describes how GFS and Bigtable used Chubby to elect their masters. A majority of replicas elects the Chubby master and promises to preserve its leadership for a lease interval. The master replicates writes to a majority before acknowledging them. A separate [client session lease, §§2.8–2.9](https://static.usenix.org/events/osdi06/tech/full_papers/burrows/burrows.pdf#page=7) keeps the client’s locks alive. The client library estimates expiry conservatively using a bound on relative clock rates and disables its cache when uncertain. A master election can extend the effective session lifetime.

**Published protocol.** Chubby’s locks are advisory. A lock blocks a conflicting acquisition. Other clients can still access the associated file. The [lock generation advances on transition from free to held, §2.3](https://static.usenix.org/events/osdi06/tech/full_papers/burrows/burrows.pdf#page=4). A holder can request a *sequencer* containing the name, mode and generation, then pass it to the server performing the effect. Burrows describes checking the mode and validating the sequencer against the server’s Chubby cache or against the latest sequencer that server has observed. For unmodified servers, [Chubby’s lock-delay, §§2.4 and 2.6](https://static.usenix.org/events/osdi06/tech/full_papers/burrows/burrows.pdf#page=5) postpones the next grant after a holder fails or becomes unreachable. Ordinary release permits immediate acquisition.

**Limits of the evidence.** The election example recommends passing sequencers. It does not show that every client durably coupled a maximum to every external write. A server comparing only its observations has the same gap as R. Burrows calls the delay imperfect. It reduces exposure at the cost of slower takeover. Any finite delay can be exceeded in the model above.

**A documented client.** In [*Bigtable*, OSDI 2006, §5.2](https://static.usenix.org/events/osdi06/tech/chang/chang_html/#section:tabletassignment), Fay Chang and colleagues describe how each tablet server takes an exclusive lock on its own uniquely named Chubby file. It stops serving its tablets if it loses the lock. After reported lock loss or repeated missed probes, the master tries to acquire that server’s lock. Only on success does it delete the file, preventing reacquisition, and make the tablets eligible for reassignment. A missed probe triggers investigation. It cannot authorize reassignment on its own. This is a membership protocol, with no per-write downstream fence established by this account.

The authors [measured the availability cost, §4](https://static.usenix.org/events/osdi06/tech/chang/chang_html/#section:infrastructure). Across 14 Bigtable clusters using 11 Chubby instances they report an average of **0.0047% of Bigtable server hours** with some data unavailable because Chubby was unavailable, including network problems. This measures a dependency in that deployment. It gives no rate for stale writes.

### When the same master comes back

In [*Paxos Made Live*, 2007, §7](https://www.read.seas.harvard.edu/~kohler/class/08w-dsi/chandra07paxos.pdf#page=12), Tushar Chandra, Robert Griesemer and Joshua Redstone report finding a mismatch between Chubby’s contract and its database. A replica could submit a database operation, lose mastership and regain it before the operation finished. The operation could succeed even though Chubby required it to fail. Checking the server’s identity would miss the interruption.

Their [epoch design, §5.3](https://www.read.seas.harvard.edu/~kohler/class/08w-dsi/chandra07paxos.pdf#page=7) gave each continuous period of mastership a distinct identity. The database stored that epoch and [tested it atomically with the operation, §5.6](https://www.read.seas.harvard.edu/~kohler/class/08w-dsi/chandra07paxos.pdf#page=9). This is an example of equality working because the database itself knows the current term. It protects operations **inside Chubby**. The mechanism grants no such protection to an independent catalog.

### HDFS elects a candidate, then fences the journal

The [Apache HDFS 3.4.2 account of automatic failover](https://hadoop.apache.org/docs/r3.4.2/hadoop-project-dist/hadoop-hdfs/HDFSHighAvailabilityWithQJM.html#Components) separates the election from the edit log. Expiry of the active controller’s coordination session removes its lock. A healthy contender’s controller can acquire it and initiate failover. The [standby catches up on the journal before promotion](https://hadoop.apache.org/docs/r3.4.2/hadoop-project-dist/hadoop-hdfs/HDFSHighAvailabilityWithQJM.html#Architecture).

Todd Lipcon’s [*Quorum-Journal Design*, 2012, §§2.2–2.5](https://issues.apache.org/jira/secure/attachment/12547598/qjournal-design.pdf#page=5) explains how the log itself enforces ownership.

1. The candidate reads the highest promised epochs from a majority of journal replicas and proposes a number above their maximum.
2. Each replica accepts a new proposal only if it advances its durable promise. The candidate needs a majority. Subsequent edit requests carry the epoch, and replicas reject epochs below their promises.
3. Every possible write majority now contains a replica that will refuse a fresh edit from the old writer. A lagging minority might still accept it. The successor recovers the unfinished log before starting a new segment.

Unlike the catalog in the diagram, the journal establishes its own epoch before the first new edit. The election result alone cannot authorize an append. The fence protects quorum writes. [Apache explicitly warns about stale reads from the former active](https://hadoop.apache.org/docs/r3.4.2/hadoop-project-dist/hadoop-hdfs/HDFSHighAvailabilityWithQJM.html#Configuration_details).

**Deployment evidence.** In [Uber’s 2023 migration account](https://www.uber.com/us/en/blog/hadoop-namenode-container/), Matt Mathew and colleagues describe using the quorum journal and observing read failures during migration as older observer machines fell behind on edits. Those observers were a different read path from the former active. The report establishes production use. It leaves the precise release unspecified and gives no evidence that a stale writer defeated the fence.

### MemoryDB puts leadership in the log

[Yacine Taleb and colleagues, *Amazon MemoryDB*, 2024, §4.1](https://cdn.amazon.science/e0/1b/ba6c28034babbc1b18f54aa8102e/amazon-memorydb-a-fast-and-durable-memory-first-cloud-database.pdf#page=4) describe a log in which each append names the entry it expects to follow. A candidate acquires leadership by appending a leadership entry. If two candidates saw the same last entry, the first successful append invalidates the other’s precondition. A replica that missed an acknowledged update must catch up before it can win.

The leader records renewals in that log. Other replicas wait longer than the lease duration after observing a renewal before campaigning. A leader unable to renew stops serving reads and writes at expiry. This lets it serve reads locally while its lease is valid. Correct local reads depend on the timing and demotion rules in addition to the log’s ordering.

**Why keep a leader if the store supports conditional writes?** [Marc Brooker’s accompanying essay](https://brooker.co.za/blog/2024/04/25/memorydb.html) explains that waiting for each append to learn the next expected position can impede pipelining. He illustrates a journal that conditionally changes its designated writer and checks that identity on appends. This is a design alternative in the essay. The paper describes the predecessor check above. The transferable reason to coordinate is to let one writer keep several operations in flight or serve local reads when a lease makes that safe.

### CephFS orders the removal of access

The [CephFS client eviction protocol](https://docs.ceph.com/en/latest/cephfs/eviction/#background-blocklisting-and-osd-epoch-barrier) illustrates another way to exclude A. A metadata server evicts the client and the storage cluster records the block in a versioned map. Distribution takes time. Before another client exercises newly granted rights over the same objects, it must have a map at least as recent as the eviction. On restart the metadata server requires the latest map because the barrier itself was volatile.

Here the storage layer participates by enforcing access revocation. A coordinator dropping A’s session alone would leave A’s path to storage open. The handoff also orders B’s access after the revocation, much as the catalog can require B to confirm its fence before reading.

### Google’s cron service and uncertain outcomes

In [*Site Reliability Engineering*, 1st ed., 2016, ch. 24, “Distributed Periodic Scheduling with Cron”](https://sre.google/sre-book/distributed-periodic-scheduling/#the-leader), Štěpán Davidovič describes how the leader records the start of a launch attempt through a Paxos quorum, interacts with the datacenter scheduler and records completion of the attempt. A successor finding only the start cannot tell whether the scheduler acted.

The chapter requires a deposed leader to stop. It describes [safe repetition or conclusive lookup](https://sre.google/sre-book/distributed-periodic-scheduling/#resolving-partial-failures) for unfinished launches and illustrates identification by job and scheduled time. The actual lookup is more involved. The account leaves scheduler-side epoch enforcement unspecified. Even if the scheduler blocks every future command from A, B still has to resolve the last command A sent before takeover.

## What survives a restore?

**Published observation.** The Chubby team [reports a rollback to an old snapshot that lost 15 hours of data](https://www.read.seas.harvard.edu/~kohler/class/08w-dsi/chandra07paxos.pdf#page=12). They rebuilt several datasets. The paper leaves open whether the rollback affected external fencing tokens. It separately describes [rebuilding a replica with damaged storage as a nonvoter](https://www.read.seas.harvard.edu/~kohler/class/08w-dsi/chandra07paxos.pdf#page=6) to avoid breaking promises the replica may have forgotten.

**Identity and retention.** In [his lease model, assumption A7](https://brooker.co.za/blog/2026/11/30/correctness.html), Brooker keeps lock records while a session or resource might still rely on a fence. He later [reported an identity bug in that client](https://brooker.co.za/blog/2026/12/08/incorrectness.html). A process fork could give two independent processes the same owner identity. A check that distinguished owners perfectly in the model could treat both processes as one. This was a finding about the client, with no production incident established.

**Deductions for the catalog.** A quiet market can still have an old publication in transit. Evicting its highest grant on an idle timeout can let 41 through just as surely as restoring an old replica. Retain the fence while old commands can reach that identity, or retire the identity permanently. The cases below assume the normal history no longer suffices to decide who may write.

| Lost state | First unsafe or blocked action | Condition for resuming publication |
| --- | --- | --- |
| C loses its grants. R remembers 42. | New low numbers are rejected. Reusing 42 makes two owners indistinguishable. Even restarting at 43 can fail if C once issued 50 and that message is still travelling. | Isolate the old issuer. Account for outstanding leases and install a fence above every grant ever issued. If that upper bound is lost, have every recipient switch to a new authority identity and reject the old one before reopening. |
| R restores a copy from before 42. C is intact. | A’s 41 can pass again. Reinstalling 42 alone cannot recover the corrected edition or tell B whether its write committed. | Keep the restored copy out of service. Recover the pointer, fence and relevant operation outcomes from authoritative history. Reconcile any missing effects and install a fresh fence before admitting writers. |
| Both histories are uncertain, or the market is deleted and recreated. | Old messages can look like first writes to a new object with the same name. | Establish a fresh identity for the protected scope, reject the old identity on every path and reconstruct the accepted state from independent evidence. Leave disputed changes blocked if that evidence is gone. |

Waiting out known lease lifetimes can retire timed rights under the [clock and recovery assumptions of Gray and Cheriton](https://web.stanford.edu/class/archive/cs/cs240/cs240.1076/readings/89-leases.pdf#page=2). It cannot drain an unbounded queue. During recovery the resource owner must also exclude old writable copies, including any that could return after a partition.

## How to test the handoff

These are proposed checks for a system that promises exclusion from confirmed handoff. Inspect R’s durable history, including after failover. A worker’s error alone says little about what committed.

1. Let a valid publication under 41 succeed. Hold a second one in transit. Install 42, then deliver the held command. The first publication remains until B changes it, the delayed one has no effect, and a valid publication under 42 succeeds.
2. Deliver A’s removal just before B’s read, then repeat just after it. If R accepts the removal, B must see it or lose the revision check and retry. If B installed a fence first, R must reject A’s late removal. Inspect the final item list in both runs.
3. Lose the reply to installation of 42 and fail over R. Confirm the new authority can establish the outcome before B relies on it. If 42 committed, replay 41 against the promoted replica and verify rejection. Repeat after idle cleanup.
4. If the promise starts at expiry, let 41 expire **without a successor** and deliver the held command. A resource that checks only the maximum will fail this stronger test.

## When to leave the lock out

[Marc Brooker’s account of Amazon’s practices](https://aws.amazon.com/builders-library/leader-election-in-distributed-systems/) describes using leases to assign work while allowing an underlying database to protect correctness if two leaders overlap. For the catalog, start with the consequence of allowing both workers to run.

| Requirement | Smallest sufficient decision | Cost during a failure |
| --- | --- | --- |
| Anyone may build the same immutable edition. | Tolerate duplicate work if identical results are interchangeable. Add a best-effort lease only when wasted capacity warrants it. | Builders can keep working without C if capacity allows. |
| Nobody may overwrite a change made since reading. | R checks the expected revision and changes the pointer atomically. [Conditional requests illustrate this lost-update rule](https://www.rfc-editor.org/rfc/rfc9110.html#section-13.1.1). Recompute on conflict. | Requires R’s authoritative state. A former publisher with a fresh revision could still succeed. |
| Only the designated publisher may act after handoff. | If R can own both designation and publication, check the current tenure locally. With separate coordination, require an ordered grant and a confirmed fence at each effect owner. | A new owner waits for every required authority. Consensus can keep the grant service available through some failures. |

**If the recipient cannot participate**, see whether the effect can move. A store that accepts unconditional writes can hold separate immutable editions while a cooperating catalog controls which one readers see. This works only if readers follow that pointer and old writers cannot change the chosen edition. A proxy that checks a token and then forwards an unconditional command has the original race on its last hop.

If the effect is irreversible and only that recipient can perform it, safe takeover needs proof that the old path is disabled and outstanding commands have finished or can no longer take effect. Without that proof or enforceable timing bounds, the choices are to wait or explicitly accept overlapping effects. Deduplicating identical requests still allows two different, conflicting instructions.

**Two questions remain for a new workload.** Does every write path enforce the same rule? Must exclusion begin at expiry, at confirmed handoff, or is the danger simply stale data? For this catalog, if the sole rule is that the live edition never goes backwards, compare the source revision at publication and let publishers compete.
