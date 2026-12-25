# Optimistic locking

[Pattern catalog](../README.md) · [Request idempotency](request-idempotency.md) · [Retry with backoff](retry-with-backoff.md)

Architectural study · 2026-12-16

**An atomic version check lets ≤1 writer replace a revision.** Writers changing *different* records can each pass and jointly break a multi-record invariant. Ask: **what could another actor change that invalidates this decision?** (incl. read-only and newly inserted records).

| Decision depends on | Target-only check catches | Authority needs |
| --- | --- | --- |
| Exact record reviewed | Competing edit/delete (if old revs never return) | Atomic rev CAS |
| Several fields on record | Unrelated edits also reject | Merge only semantically independent edits obeying rules |
| Rule/price elsewhere | Target edits only | Check terms at decision or get owner commitment |
| Total across records | Chosen record only | Protect all inputs (incl. membership) or enforce total directly |
| Absence of match | Distinct-ID inserts both pass | Guard search range or unique constraint on shared key |
| Multiple atomic changes | Each single write passes | Single atomic outcome or explicit acceptable intermediates |

## Single-record check and lost updates

Hypothetical venue: web allocation `40` (ceiling `60`). Planners A (`+5 → 45`) and B (`+3 → 43`) read `40` (rev `7`) unlocked. A submits `45` on rev `7` → service atomically checks rev `7` + ceiling and commits `45` (rev `8`; replicas share one commit order). B submits `43` on rev `7` → rejected (`7 ≠ 8`, no change; `43` fits ceiling yet derived from `40`; only B’s instructions decide if `48` is valid). **Omitted check = lost update:** B unconditionally overwrites `45` with `43`; both succeed, losing A’s `+5` (serializing final writes omits B’s read→write dependency)—P4 / H4 ([Berenson et al. 1995 §4.1](https://arxiv.org/pdf/cs/0701157#page=7)).

### What makes the check trustworthy

Modeled on [RFC 9110 §13.1.1](https://www.rfc-editor.org/rfc/rfc9110.html#section-13.1.1), four invariants make version checks trustworthy:

1. **Bind rev to observation:** Return value + rev together (lagging replicas return a coherent old pair the owner validates, though stale reads hurt progress).
2. **Preserve original rev:** Intermediaries route/auth, never refresh rev in transit.
3. **Cover every writer:** Imports/repairs/jobs bump rev; dependent writers check+write atomically (two replicas checking `7` before unconditional writes both pass).
4. **Prevent rev reuse (ABA):** `40→45→40` and delete+recreate must produce distinct revs; equality needs distinct state IDs, not client ordering ([RFC 9110 §§8.8.3–8.8.3.2](https://www.rfc-editor.org/rfc/rfc9110.html#section-8.8.3) opaque tags; detecting edits > value comparison).

## Write skew, phantoms, and cross-service bounds

Web and box office share a `100`-seat pool (starting `40` each); authority checks only the written channel’s rev:

| Step | Planner A | Planner B | Total |
| --- | --- | --- | --- |
| Read | Web `40` (rev `7`), box office `40` (rev `2`) | Same | `80` |
| Decide | `+15` web (`95`) | `+15` box office (`95`) | `80` |
| A submits | Web rev `7` → `55` (rev `8`) | Keeps plan | `95` |
| B submits | | Box office rev `2` → `55` (rev `3`) | **`110`** |

**Write skew** ([Berenson et al. §4.2 H5 & A5B](https://arxiv.org/pdf/cs/0701157#page=8); cycle in [Bernstein, Hadzilacos & Goodman 1987 preface](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/05/preface.pdf#page=2), [ch. 2 §§2.2–2.3 pp. 32–33](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/05/chapter2.pdf#page=8)): snapshot isolation blocks same-item conflicts, admits disjoint-item skew even inside one tx.

* **Fixed pair:** Validate both revs with either write, or re-evaluate total excluding competing writes through commit (preliminary read races).
* **Phantoms (changing set):** With `20` seats left, each planner opens a new channel for `15`—checking read rows misses inserts ([Bernstein et al. ch. 3 §3.7 pp. 64–66](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/05/chapter3.pdf#page=18)). Use an **event rev** returned with a coherent view and checked/bumped on every capacity/membership/allocation change (still test capacity for lone writers), or enforce the sum over all channels at commit. Narrow rules (one claim per performance + seat `12`) can use a shared unique key.
* **Three non-stale failures:** **Read skew** ([Berenson et al. §4.2 A5A](https://arxiv.org/pdf/cs/0701157#page=9): mid-transfer read of `40/40→30/50` sees `90` vs. `80` → snapshot/read check); **changed external rule** (sales closed without editing allocation → order closure vs. acceptance); **partial commit** (two version-checked transfer writes where write 2 loses leaves a real shortfall → single atomic outcome).

### When another service owns the price

Catalog owns prices; [Orders](../../../examples/messaging/orders/README.md) owns drafts ([HTTP outcomes](../../architecture/messaging/contracts.md#http-outcomes-for-orders)): Orders sees no draft and Catalog confirms `40` (rev `7`) → Orders prepares draft while Catalog publishes `45` (rev `8`) → Orders commits draft at `40` with Catalog uninvolved. Draft revs miss remote price edits; lookup proves price only at lookup time. Business picks binding: a Catalog quote honored through acceptance keeps `40`, whereas current-at-commit pricing needs Catalog participation/locking. Matching retries of accepted drafts return saved terms without re-pricing. Without cross-owner atomicity, workflows model commitments vs. unsettled state ([Helland CIDR 2007 p. 9](https://www.cidrdb.org/cidr2007/papers/cidr07p15.pdf#page=9)).

## OCC, offline locks, and isolation

* **OCC ([Kung & Robinson 1981 §§1–3.1](https://www.eecs.harvard.edu/~htk/publication/1981-tods-kung-robinson.pdf), [serial §§3.1–4](https://www.eecs.harvard.edu/~htk/publication/1981-tods-kung-robinson.pdf#page=6)):** Speculatively reads/prepares, validates earlier writes against **all** later reads (parallel variant tracks overlapping writes), catching write skew. Single-rev checks are narrower (safe only if every invalidating edit bumps that rev) yet over-reject unrelated fields (label vs. count).
* **Offline gap:** [Rice (Fowler *PoEAA* 2002](https://www.informit.com/store/patterns-of-enterprise-application-architecture-9780321127426), [ch. 16](https://www.oreilly.com/library/view/patterns-of-enterprise/0321127420/ch16.html), [Optimistic Offline Lock)](https://martinfowler.com/eaaCatalog/optimisticOfflineLock.html) carries validation state across multi-request gaps into one commit tx; a serializable tx starting only at Save sees a legal write of `43`.
* **Isolation labels:** [Kleppmann (*DDIA* ch. 7)](https://www.oreilly.com/library/view/designing-data-intensive-applications/9781491903063/ch07.html) & [Hermitage](https://martin.kleppmann.com/2014/11/25/hermitage-testing-the-i-in-acid.html) ([P4, G2-item](https://github.com/ept/hermitage#summary-of-test-results)): tested PostgreSQL Repeatable Read blocked lost updates while admitting write skew; MySQL/InnoDB Repeatable Read admitted both (interleaving tests, not prod rates).

## Who decides after a conflict?

| Delegated authority | Response to rev `8` (`45`) | Must remain true |
| --- | --- | --- |
| “Approve `40→43`.” | **Reject.** Keep draft, show `45`, ask B. | `43` cuts seats; `48` exceeds approval. |
| “Add sales note.” | **Merge** vs. base if independent. | Separate fields ≠ independent (“43 seats left”); validate merge vs. base rev. |
| “Add `3` if fits.” | **Retry from fresh read:** `48` vs. rev `8`, recheck limits. | Keep conditions; partial grant needs permission. |

[Khorikov (2017 §3)](https://enterprisecraftsmanship.com/posts/optimistic-locking-automatic-retry/) warns auto-retry strips user review vs. [Kung & Robinson (p. 220)](https://www.eecs.harvard.edu/~htk/publication/1981-tods-kung-robinson.pdf#page=8) restarting tx—distinction is delegated authority. Never re-stamp rev `8` onto stale `43`; restarting a serialization abort of “approve rev `7`” must still require rev `7`. **Relative-delta trap:** two planners adding `+5` to reach `45` overshoot on retry; auto-retry needs delegated rule on new facts, full condition/lifecycle recheck, duplicate safety. **Missing reply ≠ conflict:** rev bump may be your own first attempt committing—resolve via [request idempotency](request-idempotency.md) first; keep irreversible effects (tickets) out of speculative work.

## Coordination, contention, and progress

* **Pessimistic locks & fencing:** [Rice’s Pessimistic Offline Lock](https://martinfowler.com/eaaCatalog/pessimisticOfflineLock.html) locks the *event* pre-calculation (channel-only leaves write skew), trading waits and expiry recovery. Expiring locks need resource fencing; even [two correctly fenced writes can lose a change](distributed-lock.md#can-two-correctly-fenced-writes-lose-a-change) without fence-before-read or expected rev ([distributed lock](distributed-lock.md)).
* **Serializability & SSI:** Serial order can differ from commit order: overlapping allocation + sales-flag closure has one-way read→write dependency, committing as allocate→close even if close finishes first. [Ports & Grittner (2012 §3.3)](https://www.vldb.org/pvldb/vol5/p1850_danrkports_vldb2012.pdf#page=4) show SSI admits single dependencies while conservatively aborting potential cycles; “open at commit” needs an explicit ordered check.
* **Contention & retries:** [Kung & Robinson (§§6–7)](https://www.eecs.harvard.edu/~htk/publication/1981-tods-kung-robinson.pdf#page=13) avoid lock overhead at low contention; [Bernstein et al. (ch. 4 §4.4 p. 130)](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/05/chapter4.pdf#page=18) favor early 2PL over wasted aborts; [Agrawal, Carey & Livny (1987 §5.6)](https://pages.cs.wisc.edu/~yxy/cs839-s20/papers/cc_modeling_1987.pdf#page=31) show blocking wins at medium/high utilization, optimistic with spare capacity (both degrade at high concurrency). Measure hot conflicts/attempt, wasted work/commit, waits, abandonment. Ten unjittered contenders (1 winner/round) take **55 attempts** (`N(N+1)/2`—see [retry with backoff](retry-with-backoff.md) for Brooker 2015 & jitter). Continuous arrivals can starve contenders; bound retries, fail fast, or queue fairly ([Saltzer & Kaashoek 2009 ch. 9 v5.0 §9.5.5](https://ocw.mit.edu/courses/res-6-004-principles-of-computer-system-design-an-introduction-spring-2009/atomicity_open_5_0.pdf#page=79)).

## Evidence from deployed systems

| System & source | Observed mechanism / metric | Transferable boundary / limit |
| --- | --- | --- |
| **Duolingo** ([Noble 2025: old](https://blog.duolingo.com/optimistic-locking/#taking-a-look-under-the-hood), [new](https://blog.duolingo.com/optimistic-locking/#the-power-of-positive-thinking), [appx](https://blog.duolingo.com/optimistic-locking/#appendix), [test](https://blog.duolingo.com/optimistic-locking/#test-monitor-safeguard), [results](https://blog.duolingo.com/optimistic-locking/#ending-on-a-high-note)) | Replaced row lock across remote fetches (>50% path; alerts **>20 min** late) with rev CAS + retry; negligible lock load, higher commit load, reminder update tx **~16 ms → <1 ms**, schedule updates **≥10 s**. | Retries “rare” (no denominator/rate); no shared percentile/boundary for 16 ms vs. ≥10 s; appx race hypothetical; rev proves no remote freshness, once-only send, or DB isolation. |
| **Percolator** ([OSDI 2010 §2.2](https://www.usenix.org/legacy/events/osdi10/tech/full_papers/Peng.pdf#page=3), [§§2.4–2.5](https://www.usenix.org/legacy/events/osdi10/tech/full_papers/Peng.pdf#page=7)) | Snapshot isolation checking written cells; duplicate-page workers collided on reprocess notice → weaker signal permitting multiple follow-ups. | Admits write skew; no duplicate-group conflict %; safe because reprocessing is idempotent, unlike seat grants. |
| **Google F1** ([VLDB 2013 p. 2](https://www.vldb.org/pvldb/vol6/p1068-shute.pdf#page=2), [§§5–5.1](https://www.vldb.org/pvldb/vol6/p1068-shute.pdf#page=5), [parent](https://www.vldb.org/pvldb/vol6/p1068-shute.pdf#page=6)) | Clients send read-row mod timestamps; server rechecks in short pessimistic tx (all writers bump timestamps); child limits (keywords/ad group) guarded via shared parent timestamp. | Hybrid optimistic-decision / pessimistic-commit; busy-counter contention lacks measured rate. |
| **Aurora DSQL** ([§8.2](https://arxiv.org/pdf/2607.13276v2#page=11); [27 Aug 2026](https://aws.amazon.com/about-aws/whats-new/2026/08/aurora-dsql-foreign-key-constraints/); [docs](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/working-with-foreign-key-constraints.html)) | FK checks parent exists on ref and catches competing delete at commit while allowing non-key edits (rename). | Referential existence only, not price freshness; no conflict rate. |
| **FoundationDB** ([2021 §2.4.2](https://www.foundationdb.org/files/fdb-paper.pdf#page=4), [p. 5](https://www.foundationdb.org/files/fdb-paper.pdf#page=5), [§5.1](https://www.foundationdb.org/files/fdb-paper.pdf#page=9), [p. 10](https://www.foundationdb.org/files/fdb-paper.pdf#page=10)) | Clients send read/write key ranges to Resolvers (catches empty-range phantoms unless excluded); all Resolvers must agree; CloudKit averaged **0.73%** conflicts/month. | Resolver 1 recording a write later aborted by Resolver 2 can falsely abort overlapping tx (minor while single-Resolver dominates); multi-tenant mean ≠ hot-event rate. |
| **Kubernetes** ([API](https://kubernetes.io/docs/reference/using-api/api-concepts/#updates-to-existing-resources); [#67761](https://github.com/kubernetes/kubernetes/issues/67761); [#133274](https://github.com/kubernetes/kubernetes/issues/133274)) | Optimistic per-object updates; pod creates conflicted on shared quota (#67761). With **two 3,000-deployment quotas** (#133274), charging quota 1 then failing quota 2 exhausted quota 1 early until recalculation. | Repro without frequency/repair time; failed create may mutate sibling counters—choose reconciliation vs. unified boundary. |
| **Wikimedia** ([T181704](https://phabricator.wikimedia.org/T181704#3915929), [T182008](https://phabricator.wikimedia.org/T182008#3978694), [missing](https://phabricator.wikimedia.org/T182008#3978750); [WMDE](https://meta.wikimedia.org/wiki/WMDE_Technical_Wishes/Edit_Conflicts#Major_changes_since_November_2018), [Mar 2020](https://meta.wikimedia.org/wiki/WMDE_Technical_Wishes/Edit_Conflicts#Deployment_roadmap)) | **1,605–1,951** logged edit conflicts/day (1–15 Feb 2018). Redesign kept original rev, current rev, draft, forcing explicit per-paragraph choice (default on 3 Wikipedias Mar 2020). | Raw logs lack save denominator, unique users, and may drop events; pre-redesign counts cannot measure redesign effect. |
| **Gap PO** ([Fowler 2013](https://martinfowler.com/articles/gap-scms-po/fallback.html)) | Versioned POs saw rare conflicts; cross-aggregate edits used one **global write lock**, succeeding year 1 on low volume. | Workload judgment; no portable threshold. |

## When a simpler design suffices

Direct atomic commands (“grant 3 seats if available”) need no read/rev; static non-overlapping channel quotas allow local decisions until reallocation (trading stranded seats); low cross-aggregate volume permits coarse locks (Gap PO). **Boundary checks** (with local overlap rate, abort cost, delegation): (1) Can two proposals each pass and jointly break a rule? (2) On conflict, can the recipient prove why the next proposal still reflects the actor’s choice?
