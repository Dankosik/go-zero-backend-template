# Optimistic locking

[Pattern catalog](../README.md) · [Request idempotency](request-idempotency.md) · [Retry with backoff](retry-with-backoff.md)

Architectural study · 2026-12-16

**An atomic version check lets at most one writer replace a given revision.** Writers changing different records can each pass that check and jointly break a rule that depends on both records.

**What could another actor change that would make this decision wrong?** For each answer, identify how the authority would detect or prevent that change before accepting the proposal. This includes changes to records the actor only read, and sometimes the arrival of a record that did not exist.

| What the decision depends on | What checking only the target catches | What the authority needs |
| --- | --- | --- |
| The exact record reviewed | A competing edit or deletion, provided old revisions cannot become valid again | Compare the original revision and replace the record atomically |
| Several fields on that record | Even an unrelated edit can cause a rejection | Merge only changes that preserve each other’s meaning and the record’s rules |
| A rule or price read elsewhere | A change to the target, but no change confined to the rule or price | Check the relevant terms at the agreed decision point or obtain a commitment from their owner |
| A total over several records | Concurrent changes to the chosen record only | Protect all inputs to the total, including membership, or enforce the limit directly |
| The absence of a match | Two new records with different identities can both pass | Protect the search range or enforce exclusivity on a shared key |
| Several changes that must succeed together | Each write can be valid on its own | Give all changes one atomic outcome or define which intermediate states the business accepts |

## Two decisions about one allocation

Suppose a venue gives its web channel an allocation of 40 seats, with a fixed ceiling of 60. Two planners independently decide to increase the allocation. Each needs time to consult a different sales forecast. Holding exclusive access throughout would keep the second planner waiting even if the first abandons the edit.

The following histories are hypothetical. Every arrow and revision number in the diagram is illustrative. Time runs down. The planners own their decisions and retain their drafts. The allocation service owns the committed count, the ceiling and the revision. Its replicas must agree on one order for competing changes to this allocation.

~~~text
Planner A                 Allocation service                 Planner B
    │                              │                              │
    │──── read web allocation ────▶│◀──── read web allocation ────│
    │◀──── 40 at revision 7 ───────│────── 40 at revision 7 ─────▶│
    │                              │                              │
 decide +5                         │                          decide +3
    │──── propose 45 based on 7 ──▶│                              │
    │                         check 7 and ceiling                 │
    │                         commit 45 at 8                      │
    │◀──── accepted at 8 ──────────│                              │
    │                              │◀── propose 43 based on 7 ────│
    │                         7 differs from 8                    │
    │                              │──── stale, no change ───────▶│
~~~

**Normal commit.** A sends the allocation’s identity, the revision shown with the count and the proposed replacement. The authority checks the revision and the ceiling, installs 45 and advances the revision as one indivisible operation. Its state is now 45 at revision 8. The service held no reservation for either planner during the consultation.

**Lost update if the check is omitted.** Keep both reads and A’s commit. Let B unconditionally replace 45 with 43. Both planners receive success. The next reader sees 43, although applying both increases in either order gives 48. A’s five seats have disappeared. Serializing just the two final writes still permits this history. The missing dependency runs from B’s earlier read to B’s replacement. This is the business-level analogue of P4 in [Berenson et al., *A Critique of ANSI SQL Isolation Levels*, 1995, §4.1, history H4](https://arxiv.org/pdf/cs/0701157#page=7).

**Rejected stale decision.** In the diagram, 43 still satisfies the ceiling. The reason to reject it is that B calculated it from 40. Whichever proposal commits first consumes revision 7, so the other cannot match it. Here B’s attempt changes nothing. The next authoritative read still returns 45 at revision 8 if nobody else intervenes. Only B’s instructions can tell the service whether 48 would be acceptable.

### What makes the check trustworthy

One published example of this contract is [RFC 9110, §13.1.1](https://www.rfc-editor.org/rfc/rfc9110.html#section-13.1.1). The origin evaluates the client’s precondition against the current representation before acting. For the venue, the following assumptions turn a comparison into protection against lost updates.

* **Bind the revision to the observation.** Return the value and its revision together. Pairing an old value with a separately fetched, newer revision lets a stale calculation pass. A lagging copy can supply an old but coherent pair if the owner validates it against current state. Repeated reads from that copy can still prevent progress.
* **Preserve the original revision.** An intermediary can authenticate the planner and route the proposal. Refreshing the revision on the way to the owner would certify a value the planner never saw.
* **Cover every writer.** Imports, repairs and background updates must change the revision when they change covered facts. Every writer making a dependent replacement must also honor the check. If two replicas independently check 7 and later submit unconditional writes, both checks can succeed.
* **Prevent revision reuse.** If the promise covers intervening edits, a change from 40 to 45 and back to 40 must leave a different revision. This is the ABA problem. A deleted allocation’s old revision must also fail against a new allocation with the same name. Equality needs distinct identities for those states. The client need not order them. [RFC 9110, §§8.8.3–8.8.3.2](https://www.rfc-editor.org/rfc/rfc9110.html#section-8.8.3) illustrates comparison of opaque tags. Detecting every intervening edit is a stronger requirement than comparing current content.

## Two successful writes and an impossible total

Change the venue’s rule. Web and box office now draw from a shared pool of 100 seats. The sum of their allocations must never exceed 100. Start a new history with 40 seats each. The authority checks only the revision of the channel being changed.

| Step | Planner A | Planner B | Committed allocations |
| --- | --- | --- | --- |
| Read | Sees web 40 at revision 7 and box office 40 at revision 2 | Sees the same pair | 40 + 40 = 80 |
| Decide | Add 15 to web. The total would be 95. | Add 15 to box office. The total would be 95. | 40 + 40 = 80 |
| A submits | Web still has revision 7. Commit 55 at revision 8. | Retains the earlier decision. | 55 + 40 = 95 |
| B submits | | Box office still has revision 2. Commit 55 at revision 3. | **55 + 55 = 110** |

This is **write skew**. Both writes survive. A’s observation of 40 at the box office requires A to precede B. B’s observation of 40 on the web requires B to precede A. No serial order can explain both decisions. Either planner going second would see 95 seats allocated and refuse another 15. This reasoning follows the conflict graph in [Philip A. Bernstein, Vassos Hadzilacos and Nathan Goodman, *Concurrency Control and Recovery in Database Systems*, Addison-Wesley, 1987 edition](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/05/preface.pdf#page=2), [ch. 2, §§2.2–2.3, pp. 32–33](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/05/chapter2.pdf#page=8).

A consistent initial snapshot would give both planners exactly the values shown. Under the snapshot isolation model in [Berenson et al., §4.2, H5 and A5B](https://arxiv.org/pdf/cs/0701157#page=8), overlapping writers to the same item cannot both commit. These writes touch different items. The model admits this outcome even when each planner’s reads and write form one transaction.

### Where validation must expand

**For a fixed pair**, the authority can validate both observed revisions together with either change. After A commits, B’s expected web revision fails. Equivalently, the authority can re-evaluate the proposed total against current state while excluding competing changes through commit. Checking both values in a preliminary read leaves the same race.

**For a changing set**, imagine 20 seats remain. Each planner opens a different new channel with 15 seats. Neither changes any previously read channel. Even checking every returned row misses the new member, a *phantom*. The relevant fact is the total across **all channels for this event**, including new ones. [Bernstein, Hadzilacos and Goodman, ch. 3, §3.7, pp. 64–66](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/05/chapter3.pdf#page=18) demonstrate the analogous gap with a newly inserted account.

One solution is an event revision returned with a coherent view of the allocations. Each planner submits the observed event revision. The authority checks it and advances it in the same commit as the allocation change. Every change to capacity, membership or allocated seats must participate. The first planner takes 15 and the second must reconsider with five left. An independent event can still proceed.

Alternatively, the authority can decide how many seats remain and enforce the capacity constraint directly over the whole set at commit. Both solutions require a correct capacity test. An unchanged revision alone can admit an invalid proposal from a lone writer.

For a narrower rule, a single shared key may suffice. Two buyers can each see no reservation for seat 12 at this performance. Enforcing one claim per performance and seat makes their inserts compete even if they choose different reservation numbers. This works because the rule names one seat. The limit on total allocations spans all channels.

### Three failures that look like stale writes

These are separate hypothetical histories. Each needs a different guarantee.

* **Read skew.** A transfer moves ten seats from web to box office in one commit, taking the pair from 40 and 40 to 30 and 50. A report reads web before the transfer and box office after it. It reports 90 against a real total of 80 throughout. There is no write to reject. Read both counts at one consistent snapshot or validate the complete read before releasing the report. See [Berenson et al., §4.2, A5A](https://arxiv.org/pdf/cs/0701157#page=9).
* **A changed rule.** Sales are open when A reads the event. An organizer closes sales without changing the allocation. A proposal based on the unchanged allocation can still pass. If closure must invalidate every outstanding proposal, the authority must check that sales remain open as part of accepting the allocation, with closures ordered against that check.
* **Partial commit.** Now split the transfer into two independently checked writes. The first removes ten seats. The second loses a version race and fails. Reading a consistent snapshot can now reveal a real shortfall. If the total must always be conserved, both changes need one atomic outcome. A later repair shortens the discrepancy but leaves it observable.

### When another service owns the price

In the [planned shop](../../../services/README.md), [Catalog](../../../services/catalog/README.md) owns prices and [Orders](../../../services/orders/README.md) owns the saved draft. Consider this hypothetical race on a new submission.

| Time | Orders | Catalog |
| --- | --- | --- |
| First | Finds no saved draft and checks the buyer’s expected price. | Confirms 40 at revision 7. |
| Then | Prepares the draft. | Publishes 45 at revision 8. |
| Finally | Commits a new draft for 40. | Receives no further request. |

Checking a draft revision cannot detect that price change. Even an authoritative lookup proves the price only at the lookup.

The business must specify when the price binds. A quote that Catalog promises to honor through acceptance can preserve 40. Requiring the current price at acceptance calls for Catalog to participate in that decision or prevent changes across it. A matching retry of a draft already accepted recovers the saved terms. It makes no new pricing decision.

This distinction follows [Pat Helland’s argument about uncertainty across independent owners, CIDR 2007, p. 9](https://www.cidrdb.org/cidr2007/papers/cidr07p15.pdf#page=9). Without one atomic transaction, the business workflow has to represent what each party has promised and what remains unsettled.

## How optimistic concurrency control relates to a version check

Optimistic concurrency control (OCC) lets transactions do speculative work before deciding which can commit. H. T. Kung and John T. Robinson give the reasoning in [*On Optimistic Methods for Concurrency Control*, 1981, §§1–3.1](https://www.eecs.harvard.edu/~htk/publication/1981-tods-kung-robinson.pdf). A transaction reads and prepares changes privately, undergoes validation, then publishes its changes only on success. They assume each transaction preserves integrity when run alone. Their validation establishes equivalence to a serial order of transactions.

In their [serial validation variant, §§3.1–4](https://www.eecs.harvard.edu/~htk/publication/1981-tods-kung-robinson.pdf#page=6), an earlier transaction that finished before the later one started poses no problem. For overlapping work, the validator checks the earlier transaction’s writes against **everything the later transaction read** and orders the write phases. Their parallel variant also accounts for overlapping writes. Apply the serial variant to the shared venue. If A validates first, A’s web allocation appears in B’s reads. B fails validation even though B writes only the box office allocation.

A single expected revision is a narrower form of optimistic validation. It suffices when every change that could invalidate the decision also invalidates that revision, or the authority checks the remaining conditions separately at commit. It can also reject more than necessary. Correcting a label can collide with increasing a count even if the two operations are independent.

**Where the transaction starts matters.** David Rice describes work spanning several requests in [Martin Fowler’s *Patterns of Enterprise Application Architecture*, 1st ed., Addison-Wesley, 2002](https://www.informit.com/store/patterns-of-enterprise-application-architecture-9780321127426), [ch. 16, “Offline Concurrency Patterns,” opening excerpt](https://www.oreilly.com/library/view/patterns-of-enterprise/0321127420/ch16.html). His [Optimistic Offline Lock](https://martinfowler.com/eaaCatalog/optimisticOfflineLock.html) carries the basis for validation across that gap and puts validation and update in one system transaction. Kung and Robinson have the transaction’s reads available to the validator. Rice’s application has to preserve the relevant evidence itself. A serializable transaction that begins when B presses Save may see only a perfectly legal request to set 43.

**Isolation labels can conceal differences.** Martin Kleppmann’s [*Designing Data-Intensive Applications*, 1st ed., O’Reilly, 2017, ch. 7, “Transactions”](https://www.oreilly.com/library/view/designing-data-intensive-applications/9781491903063/ch07.html) separates lost updates from write skew and phantoms. Only the opening and contents were available in the public preview. His [account of the Hermitage experiments](https://martin.kleppmann.com/2014/11/25/hermitage-testing-the-i-in-acid.html) argues for testing specific interleavings. In the [published results, columns P4 and G2-item](https://github.com/ept/hermitage#summary-of-test-results), the repeatable-read mode tested on PostgreSQL prevented lost updates while admitting write skew. The mode with the same name tested on MySQL/InnoDB admitted both. Those historical tests explain why the single-allocation race and the venue-wide race need separate checks. They say nothing about how often either race occurs in production.

## Who decides after a conflict?

The same stale revision can call for different responses. Consider two possible instructions behind B’s proposal of 43 and a separate case in which B edits a note.

| Authority delegated by the actor | Response to the newer revision | What must remain true |
| --- | --- | --- |
| “I approve changing the 40 I reviewed to 43.” | **Reject.** Preserve the draft, show 45 and ask B to decide again. | Replacing 45 with 43 would cut the allocation. Adding three to reach 48 would exceed the approval. Neither follows from B’s decision. |
| “Add this sales note to the allocation.” | **Merge.** Compare B’s draft and the current record with their common base. Preserve A’s count and carry over the note if independent. | A note promising “43 seats available” depends on the count. Separate fields alone cannot establish independence. Validate the merged proposal against the revision used to merge it. |
| “Increase the allocation by three if it still fits.” | **Retry from a fresh read.** Recalculate from 45, check all limits again and propose 48 against revision 8. | The original condition stays in force. If only two seats remain, decline. A partial grant requires separate permission. |

[Vladimir Khorikov, “Optimistic locking and automatic retry,” 2017, §3](https://enterprisecraftsmanship.com/posts/optimistic-locking-automatic-retry/) argues that automatic retry defeats the user’s opportunity to review changes. [Kung and Robinson, p. 220](https://www.eecs.harvard.edu/~htk/publication/1981-tods-kung-robinson.pdf#page=8) restart failed transactions. The difference is who can make the decision again. A system can repeat a delegated rule, including the reasoning that determines its writes. It cannot infer consent to changed terms.

Simply attaching revision 8 to the old proposal of 43 defeats the check. Even a legitimate retry must keep the original conditions. If a serialization failure forces the service to restart “approve revision 7,” the restarted decision must still require revision 7. Finding revision 8 ends that attempt in a business conflict.

Even a relative change can lose the intent. If both planners added five to meet a target of 45, the first commit achieved the goal. Repeating the second increase would overshoot. Before retrying automatically, establish that the actor delegated the decision on new facts, that the service will recheck every condition including the current lifecycle state, and that repeating the work cannot duplicate an effect.

**A missing reply is a separate problem.** A version mismatch on a second attempt could mean that the first attempt succeeded and advanced the revision. Recomputing another increase might apply it twice. Resolve the [original operation’s outcome](request-idempotency.md) before deciding whether to repeat it. Keep irreversible effects such as issuing tickets out of speculative work. Rejecting a write cannot recall a ticket.

## When to coordinate

Rejection, merging and retry govern what happens after a conflict. The choice of when to coordinate determines how much work is at risk. The isolation guarantee determines which combinations can commit.

**Pessimistic coordination** reserves the relevant state before a dependent decision. A short reservation on the event lets the second planner see the first allocation before doing the arithmetic. Reserving only each planner’s own channel leaves the same write skew. A long reservation can spare an expensive edit from being discarded, but other actors must wait and abandoned reservations need recovery. [Rice’s Pessimistic Offline Lock](https://martinfowler.com/eaaCatalog/pessimisticOfflineLock.html) weighs that cost against wasting a whole editing session.

An expiring reservation introduces another risk. [Kleppmann’s stale writer example](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html) shows a paused writer returning after a successor has written. The storage owner must reject the late write. A fencing token orders grants of ownership. An expected revision identifies the data the writer saw. Even [two correctly fenced writes can lose a change](distributed-lock.md#can-two-correctly-fenced-writes-lose-a-change) if the successor read an obsolete copy.

**Serializable execution** guarantees an outcome equivalent to some serial order. An authority can execute decisions one at a time, coordinate reads and writes with locks, or run concurrently and abort unsafe combinations. For the venue, all allocation paths must participate and the transaction must include the capacity test, the relevant set of channels and the change. Serialization cannot recover a missing rule or an earlier human observation.

**A serial order can differ from commit order.** In the sales closure example, the allocation transaction and the closure overlap. If the closure changes only the sales flag, both transactions can commit in a history equivalent to allocating first and closing second, even if the closure finishes first. Only one decision read something the other changed. The two-channel example has dependencies in both directions. [Dan R. K. Ports and Kevin Grittner, 2012, §3.3](https://www.vldb.org/pvldb/vol5/p1850_danrkports_vldb2012.pdf#page=4) explain why serializable snapshot isolation can admit a single such dependency while conservatively aborting some combinations that might form a cycle. A rule requiring the flag to remain unchanged through acceptance needs an explicit check ordered with closure.

### Contention, cost and progress

[Kung and Robinson, §§6–7](https://www.eecs.harvard.edu/~htk/publication/1981-tods-kung-robinson.pdf#page=13) see an advantage in avoiding routine lock overhead when interference is rare. [Bernstein, Hadzilacos and Goodman, ch. 4, §4.4, p. 130](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/05/chapter4.pdf#page=18) are less optimistic. They compare two-phase locking with a particular scheme that checks conflicts at completion. They expect similar checking costs at low contention and cite models favoring early locking over much of the range studied. Late detection wastes work on transactions already doomed to abort. Their comparison depends on the validation algorithm and workload. Neither analysis establishes a universal crossover point.

[Rakesh Agrawal, Michael J. Carey and Miron Livny, 1987, §5.6](https://pages.cs.wisc.edu/~yxy/cs839-s20/papers/cc_modeling_1987.pdf#page=31) reproduced opposing results by varying the resources in their simulation. Blocking tended to win at medium to high resource utilization. With enough spare capacity, optimistic execution did better. Both strategies could lose throughput as concurrency increased.

Two pressures therefore matter. A longer decision gives other writers more time to change the same allocation. It also extends the wait under exclusive access. On a busy system, discarded calculations and retries compete with new work, lengthening the next decision and inviting more collisions. Measure conflicts per attempt on the busiest allocations, work discarded per completed decision, waiting time and abandoned decisions. Rare conflicts favor optimistic editing. Expensive, frequent restarts favor earlier coordination.

In [Marc Brooker’s 2015 simulation](https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/), many writers start together on one object. In the idealized case with one winner per round and every loser returning immediately, ten writers would make **55 attempts for ten commits** by summing ten through one. Total work grows quadratically with the number of contenders. Randomized delays spread the retries in his model. His progress argument assumes a winner every round. A particular writer can still lose indefinitely if new contenders keep arriving.

An actor needs a reachable authority, a sufficiently current read and a chance to finish before the next invalidation, or an explicit turn under coordination. Bound repeated work, return a conflict while the actor can still respond, or queue competing decisions fairly. Locks carry their own progress risks when holders stall or wait on each other. [Jerome H. Saltzer and M. Frans Kaashoek, *Principles of Computer System Design*, 2009 online edition, ch. 9 v5.0, §9.5.5](https://ocw.mit.edu/courses/res-6-004-principles-of-computer-system-design-an-introduction-spring-2009/atomicity_open_5_0.pdf#page=79) separate correctness of completed transactions from the question of whether any will complete.

## Evidence from deployed systems

### Duolingo saw long lock waits and few version mismatches

**Reported interactions.** In [Caleb Noble’s 2025 account of Duolingo’s reminder service](https://blog.duolingo.com/optimistic-locking/#taking-a-look-under-the-hood), a worker used to lock a learner’s schedule, read it, fetch learner details over the network, calculate reminders and save the schedule. Other work scanned for reminders to send. Network calls took more than half the time in the update path. At peaks, notifications could arrive over 20 minutes late.

The [revised interaction](https://blog.duolingo.com/optimistic-locking/#the-power-of-positive-thinking) reads the schedule and version, prepares a replacement without holding the row lock and commits only if the version still matches. On a mismatch the worker starts again from the current schedule. The [example of two reminders overwriting each other](https://blog.duolingo.com/optimistic-locking/#appendix) illustrates the race the team sought to avoid. It is a hypothetical interleaving.

**Measurements and limits.** Noble describes [mock traffic on a replica and tracking retries during evaluation](https://blog.duolingo.com/optimistic-locking/#test-monitor-safeguard). He calls retries rare without publishing a denominator or a production conflict rate. [After rollout](https://blog.duolingo.com/optimistic-locking/#ending-on-a-high-note) he reports negligible load from locking, higher commit load and a drop from about 16 milliseconds to under one millisecond for reminder update transactions. The report also describes schedule updates taking ten seconds or more. It gives no common percentile or timing boundary for those figures. They cannot establish an end-to-end speedup of the same magnitude.

**Inference.** The worker can recalculate because its task is to schedule reminders using current information. Time spent waiting for a lock and the chance another writer changes this learner’s schedule during calculation measure different things. The schedule revision says nothing by itself about the freshness of the remote learner details or whether a notification was sent once. The account supplies no proof of either property or of a database isolation level.

### Google saw contention where many workers requested the same work

**Reported observation.** Daniel Peng and Frank Dabek describe [Percolator in Google’s web indexing system, 2010, §§2.4–2.5](https://www.usenix.org/legacy/events/osdi10/tech/full_papers/Peng.pdf#page=7). Workers processing many copies of one page conflicted when they tried to trigger reprocessing of the same group of duplicates. The authors describe low contention overall. They give no conflict percentage for this group.

**Mechanism and trade-off.** Percolator’s [transaction protocol, §2.2](https://www.usenix.org/legacy/events/osdi10/tech/full_papers/Peng.pdf#page=3) uses snapshot isolation. It checks the cells being written for intervening writes or locks. The authors explicitly identify write skew as possible. In the duplicate-page case, separate inputs converged on one shared notification. The team introduced a weaker signal that could cause multiple follow-up transactions to commit for one notification. Reprocessing the same group can tolerate repeated work. Granting seats twice for one request would violate the actor’s instruction.

### Checking a dependency without rejecting every edit

**Published design and practice.** Jeff Shute and colleagues describe [F1 managing AdWords campaign data in production](https://www.vldb.org/pvldb/vol6/p1068-shute.pdf#page=2). In the [2013 paper, §§5–5.1](https://www.vldb.org/pvldb/vol6/p1068-shute.pdf#page=5), the client collects modification timestamps for the rows it reads and returns them with its proposed writes. The server rechecks the timestamps in a short pessimistic transaction and aborts on a mismatch. Both optimistic and pessimistic writers update the relevant timestamps.

The authors [report that F1 users often protected groups of child rows through a shared parent](https://www.vldb.org/pvldb/vol6/p1068-shute.pdf#page=6) because a newly inserted row had no timestamp to return at read time. Their example of a limit on keywords per ad group illustrates the same reasoning as the venue’s event revision. F1 combines optimistic decisions with pessimistic coordination at commit. Its discussion of a busy counter illustrates potential contention without reporting a measured conflict rate.

**A narrower check.** Marc Brooker and colleagues describe enforcing foreign keys as [work in progress in the Aurora DSQL paper, §8.2](https://arxiv.org/pdf/2607.13276v2#page=11). AWS [announced support on 27 August 2026](https://aws.amazon.com/about-aws/whats-new/2026/08/aurora-dsql-foreign-key-constraints/). The [documented interaction](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/working-with-foreign-key-constraints.html) checks that a product exists when an order references it, then detects a competing deletion at commit. Renaming the product need not conflict. This protects the reference. It gives no assurance that a quoted price is current, and the example supplies no observed conflict rate.

### A range check can reject a transaction even if its rival aborts

**Mechanism.** [Jingyu Zhou et al., FoundationDB, 2021, §2.4.2](https://www.foundationdb.org/files/fdb-paper.pdf#page=4) describe clients returning the key ranges read and written. Validators called Resolvers check for later writes within the tracked read ranges. An insert into a previously empty range can therefore conflict. Reads deliberately excluded from conflict tracking provide no such protection.

The [distributed check](https://www.foundationdb.org/files/fdb-paper.pdf#page=5) requires agreement from every participating Resolver. One can record a proposed write before another rejects that transaction. The first can then reject a competing read-write transaction whose snapshot predates the proposed write, even though the write never committed. The authors report little impact because most transactions in their workload touched one Resolver.

**Measured workload.** On [one Apple production cluster, §5.1](https://www.foundationdb.org/files/fdb-paper.pdf#page=9), the authors [report an average transaction conflict rate of 0.73% over a month](https://www.foundationdb.org/files/fdb-paper.pdf#page=10). They attribute the low rate to CloudKit’s multi-tenant workload. That average gives no estimate for a single popular event. The isolation argument rests on the conflict checks, independently of how often they fire.

### One request can contend on several hidden records

**Operator reports.** The [Kubernetes API contract](https://kubernetes.io/docs/reference/using-api/api-concepts/#updates-to-existing-resources) lets the authority reject a stale replacement of one object. [Issue 67761](https://github.com/kubernetes/kubernetes/issues/67761) describes a pod creation failing because the associated resource quota had changed. Requests for distinct pods could compete on the same usage count.

In [issue 133274](https://github.com/kubernetes/kubernetes/issues/133274), a reporter configured two quotas of 3,000 deployments each. One count reached the limit while fewer deployments existed and the other count was lower. The reporter attributes this to a successful charge against one quota followed by failure on the other. The discussion describes later recalculation. This is a reported reproduction and explanation, with no measured frequency or repair time.

**Deduction.** A rejected creation does not by itself prove every related counter stayed unchanged. Decide whether temporary overcounting and rejected requests are tolerable. If they are, identify who reconciles the counts. Otherwise the counters and the creation need a common decision boundary.

### Wikimedia returned part of the decision to editors

**Observed conflicts.** Wikimedia developer Addshore distinguishes [the original page revision, the newer saved revision and the editor’s unsaved text](https://phabricator.wikimedia.org/T181704#3915929). The [published daily counts from the edit conflict log](https://phabricator.wikimedia.org/T182008#3978694) range from 1,605 to 1,951 for 1–15 February 2018. They count logged events. They provide neither a denominator of attempted saves nor a count of distinct people. The developer [flagged possible missing events in a separate log](https://phabricator.wikimedia.org/T182008#3978750).

**Resolution policy.** [Wikimedia Deutschland’s account](https://meta.wikimedia.org/wiki/WMDE_Technical_Wishes/Edit_Conflicts#Major_changes_since_November_2018) explains why the later interface required an explicit choice for each disputed paragraph. Preselecting the other editor’s text could silently discard the pending edit. The [rollout as the default on three Wikipedias in March 2020](https://meta.wikimedia.org/wiki/WMDE_Technical_Wishes/Edit_Conflicts#Deployment_roadmap) came after those counts. The counts cannot establish the effect of the redesign. The transferable lesson is to preserve the draft and its original basis so the actor can reconcile the differences.

## When a simpler design suffices

If the only instruction is to grant three seats when capacity allows, let one authority test remaining capacity and allocate in a single decision. The caller needs no preliminary read or revision. If each channel can live within a fixed share and the shares sum to at most capacity, local decisions suffice until shares must move. That simplicity can leave seats unused in one channel while another turns buyers away.

For infrequent changes spanning several records, even coarse coordination can be adequate. [Martin Fowler’s 2013 description of Gap’s purchase order system](https://martinfowler.com/articles/gap-scms-po/fallback.html) reports rare conflicts on versioned purchase orders and a single global write lock for changes across aggregates. He credits small update volumes for its success in the first year. That is a workload judgment, with no numerical threshold to import.

**What remains unresolved for a new workload** is how often decisions about the same state overlap, how costly a lost attempt is and who can authorize a different outcome. Check the boundary with two questions. Can two proposals each pass and jointly break a rule? If one loses, can the recipient explain exactly why the next proposal is still the actor’s choice?

A revision conflict requires a new decision based on the current state.
