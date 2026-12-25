# Cursor pagination

[Pattern catalog](../README.md) · [Contract ownership](../../decisions/004-contracts.md) · [Verification plan](../../../tests/README.md)

Architectural study · 2026-12-16

**A live keyset continuation resumes after a saved key in the next read's order.** A snapshot continuation also fixes a view so callers recover one ordered read while view and permissions survive. A **shopper** wants current prices and stops early; an **auditor** needs every offer at closing time including later deletions. Between pages, writes commit, replicas lag, and permissions change, so the service must define **next** and separate completion from lost state:

| Caller question | Service contract |
| --- | --- |
| Where resume? | Rank, boundary in a total order, or saved running-query state |
| Which changes appear? | Fresh read/page, minimum revision, or one fixed view |
| What may I still read? | Current authority to disclose each row (incl. saved replies) |
| How long pause? | Lifetime of tokens, query state, and retained history |

The catalog model below is hypothetical (implemented data checks live in [Notes](../../../examples/notes/) and the [verification matrix](../../../tests/README.md#minimum-failure-matrix); no paginated catalog service exists yet).

## What the boundary means

Order by `(price ASC, offer_id ASC)` using permanent globally unique IDs: **A 10, B 20, C 20, D 30, E 40, F 50**, page 1 = **A B**. Price alone fails (`> 20` drops C; `>= 20` repeats B); the pair **`(20, B)`** splits ties (requiring agreed direction, precision, collation, null order). Each row applies one change right after page 1 (`A B`) and shows **all remaining pages joined**:

| Change before page two | Live offset | Live keyset | Retained snapshot |
| --- | --- | --- | --- |
| None | C D E F | C D E F | C D E F |
| Insert X at 15 | B C D E F | C D E F | C D E F |
| Insert X at 25 | C X D E F | C X D E F | C D E F |
| Delete B (boundary) | D E F | C D E F | C D E F |
| Delete C (unread) | D E F | D E F | C D E F |
| Raise B 20 → 35 | D B E F | C D B E F | C D E F |
| Raise A 10 → 35 | D A E F | C D A E F | C D E F |
| Lower D 30 → 15 | B C E F | C E F | C D E F |
| Raise A → 35, lower D → 15 | C A E F | C A E F | C D E F |

* **ID-only anchor trap:** Deleting B loses price `20`; raising B → `35` resumes after `(35, B)` → `E F`, silently skipping C and D (saving `(20, B)` keeps both reachable, though B reappears).
* **Silent audit failure (last row):** Live keyset emits `A 10, B 20 · C 20, A 35 · E 40, F 50`—strictly increasing keys and exact count `6`, yet A repeats and D vanishes (deduping leaves `5` with no clue about the 6th).
* **Snapshot induction:** In a finite fixed total order, returned rows form an initial segment; pages are disjoint and exhaustive (single forward pass, stable eligibility). Snapshot isolation covers **one transaction** ([Berenson et al., SIGMOD 1995, §4.2](https://15721.courses.cs.cmu.edu/spring2019/papers/02-transactions/p1-berenson.pdf#page=7)); per-page transactions still allow the last-row anomaly unless view `R` persists across pages.

## Cross-request protocol and strategies

`Client → Stateless gateway → Query service (recheck access, fix filter/order/view R, optional Cursor owner) → P (A C E) & Q (B D F) → merge heads (emit A B; C/D may buffer unreceived) → page + next/end`. Any gateway resumes after `(20, B)` at `R` until exhausted (keeping last page for any replay window).

Contracts: [Stripe v1](https://docs.stripe.com/api/pagination) takes an object ID (deleted anchor unspecified); [Relay §4.4](https://relay.dev/graphql/connections.htm#sec-Pagination-algorithm) strips prefixes only if the edge exists (literally returns `A C` if B is deleted); [Google AIP-158](https://google.aip.dev/158#backwards-compatibility) warns page limits break unpaginated callers and allows resizing without moving start cuts; [RFC 8977 §2.4](https://www.rfc-editor.org/rfc/rfc8977.html#section-2.4) & [Appendix C.3](https://www.rfc-editor.org/rfc/rfc8977.html#section-c.3) allow mixed internals (Registro.it test server uses keysets for default/unique sorts and offsets otherwise, checking search terms—switching to live offsets breaks stable enumeration).

| Strategy | Next request needs | Cost & risk |
| --- | --- | --- |
| Offset | Rank in result | Simple jumps; deep scans dominate; needs fixed view against drift. |
| Object lookup | ID + position recovery | Hides sort keys; mutable/deleted anchor needs recovery rule. |
| Keyset (seek) | Cut + side | Index skips prefix; new scoring scans; page-500 jump needs boundary/extra work. |
| Suspended cursor | Handle + buffers | Reuses work; needs sticky routing or failure recovery. |
| Materialized | Handle + offset | Pays up front for unread pages; frees source versions once copied. |

Strategies combine (stateful per-partition keysets; token naming server-held `R`); live iterators inherit live consistency.

## Multi-partition merges and replica anomalies

[Graefe's *Volcano* (1994, p. 132)](https://15721.courses.cs.cmu.edu/spring2016/papers/graefe-ieee1994.pdf#page=13) across requests: **emission** requires a candidate, exhaustion proof, or lower bound from every relevant input (if `P` times out, emitting `Q`'s `B D` and advancing strands `A C`—wait within budget or fail without advancing; partial replies need a revisit contract); **state** uses one global cut if partitions reproduce `R`, whereas local-only cursors saved *post-fetch* of `C D` drop both (save pre-consumption cuts or buffer unread rows, growing with partitions × read-ahead, and translate/reject across repartitioning); **amplification** transfers 4 rows from interleaved `P`/`Q` to emit 2 (disjoint ranges skip `Q`; sparse permission filters scan thousands—page size bounds neither fan-out nor scan work).

* **Lagging replica:** Page 1 reads `P` (`A C E`) → emits `A B`, cut `(20, B)`. Page 2 hits lagging `P` (missing `C`), offering `E` vs `Q`'s `D F` → emits `D E`. `P` catches up; resuming after `(40, E)` gets only `F`—`C` vanishes permanently despite existing before and after. Fix: per-partition min revision (live) or exact `R` (snapshot; wait/reroute/fail view lost).
* **Advancing replica:** Under monotonic reads ([Terry et al., PDIS 1994, §3.2](https://pages.cs.wisc.edu/~remzi/Classes/739/Fall2018/Papers/bayou-sessions94.pdf#page=4)), if `A → 35` and `D → 15` committed pre-scan, reading old replicas (`A B`) then current ones (`C A`, `E F`) duplicates `A` and omits `D` with zero concurrent writers and forward-only reads. Freezing `P` pre-commit and `Q` post-commit creates impossible state (`A 10`, `D 15`).
* **Timestamps & commit order:** [Spanner (Corbett et al., OSDI 2012, §§4.1 & 4.1.3)](https://www.usenix.org/system/files/conference/osdi12/osdi12-final-16.pdf#page=6) resumes with read timestamp + position using replica safe timestamps and retained history (gateway wall-clock tokens cannot fabricate this). Even current replicas miss late commits when key order precedes commit order ([Accomazzo, Sequin](https://blog.sequinstream.com/keyset-cursors-not-offsets-for-postgres-pagination/)): append-only scans need a **closed prefix**.

## Workload divergence

Geewax ([*API Design Patterns*, Jun 2021](https://www.manning.com/books/api-design-patterns), [ch. 21](https://livebook.manning.com/book/api-design-patterns/chapter-21) & [v6 rules](https://livebook.manning.com/book/api-design-patterns/chapter-21/v-6/)) permits live/snapshot views, page size as ceiling, token-as-more-work, and documented formats (vs [AIP-158 opacity](https://google.aip.dev/158#opacity)). Winand ([*SQL Performance Explained*, ch. 7](https://sql-performance-explained.com/), [§7.2](https://use-the-index-luke.com/sql/partial-results/fetch-next-page), [no-offset](https://use-the-index-luke.com/no-offset)) pairs sort key + unique ID against insert shift (no snapshot, no page jumps), while [Nelson (2016)](https://www.citusdata.com/blog/2016/03/30/five-ways-to-paginate/) accepts shallow drift-tolerant offsets and [RFC 8977 Appendix B.1](https://www.rfc-editor.org/rfc/rfc8977.html#section-b.1) notes multi-source assembly can dwarf skip cost. [Leach (2021)](https://brandur.org/fragments/offset-pagination): cursor chains serialize bulk reads—split disjoint ranges over one fixed view (watch skew). [Mackenzie, Petri & Moffat (2022, §§3–5)](https://link.springer.com/article/10.1007/s10791-021-09402-7) (3 collections): ranked score+ID lacks cheap seeks, candidate reuse gives 2 approximate methods + exact revisits, and precomputing pages wastes work when callers stop at page 1 (cost only, no writes).

## Production evidence

| System & source | Observed mechanism / metric | Transferable boundary / limit |
| --- | --- | --- |
| **Shopify** ([REST Admin](https://shopify.dev/docs/api/admin-rest/usage/pagination#limitations-and-considerations); [Martin, 2019](https://shopify.engineering/pagination-relative-cursors)) | Server links storing last sort value (even hidden aggregate) + unique ID. Test shop (`14M` products): depth `10` → offset `6.54 ms` vs seek `6.64 ms`; depth `100,000` → **`2,221.60 ms` vs `6 ms`**. | Live order only (renames duplicate/omit; new items missed). Speed shrinks write window, gives no snapshot. |
| **Slack** ([`users.list`](https://docs.slack.dev/reference/methods/users.list/), [guide](https://docs.slack.dev/apis/web-api/pagination/), [`conversations.list`](https://docs.slack.dev/reference/methods/conversations.list/#usage-info); [Hahn, 2017/2020](https://slack.engineering/evolving-api-pagination-at-slack/)) | Unordered user list; post-fetch filter (15 archived of 20 → 5 items + cursor); cursor decodes to user ID (offset & org/team shard pairs sketched, unconfirmed deployed). | Permanent filter drops advance cursor; merge deferrals (`C`) cannot. Client cannot derive cut from last item. |
| **DynamoDB & Cosmos** ([DDB Query](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_Query.html), [Scan](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_Scan.html); [Cosmos](https://learn.microsoft.com/en-us/cosmos-db/query/pagination), [session](https://learn.microsoft.com/en-us/azure/cosmos-db/consistency-levels#session-consistency)) | DDB filters can empty pages while returning `LastEvaluatedKey`; parallel scan segments resume per segment; strong reads ≠ scan snapshot. Cosmos splits stateless continuation from partition session token (min version; replicas may serve newer). | Separates position, freshness floor, and exact snapshot revision. |
| **Kubernetes** ([chunked list](https://kubernetes.io/docs/reference/using-api/api-concepts/#retrieving-large-results-sets-in-chunks), [Pod list](https://kubernetes.io/docs/reference/kubernetes-api/core/pod-v1/#get-list), [semantics](https://kubernetes.io/docs/reference/using-api/api-concepts/#semantics-for-get-and-list); [Siarkowicz, v1.34 beta 2025](https://kubernetes.io/blog/2025/09/09/kubernetes-v1-34-snapshottable-api-server-cache/)) | Token encodes collection revision + position; empty filtered pages keep cursor; v1.34 shares object refs across cached snapshots (avoiding backing-store fallback). Expired revision returns `410` with replacement token at next key in latest snapshot. | **Position survives view loss** (restart vs mixed-revision resume). Single collection; no cross-service join revision. |
| **Elasticsearch** ([pagination](https://www.elastic.co/docs/reference/elasticsearch/rest-apis/paginate-search-results), [open PIT](https://www.elastic.co/docs/api/elasticsearch/operation/operation-open-point-in-time); [Reelsen, 2021](https://www.elastic.co/blog/get-a-consistent-view-of-your-data-over-time-with-the-elasticsearch-point-in-time-reader)) | Unpinned searches shift on refresh with varying tie-breakers. PIT pins shareable shard readers (extendable per search; resend query, sort, last sort+tie-breaker, PIT ID); scroll holds server context. Old segments hold disk/FDs; updates/deletes cost visibility RAM. | Pinned reader freezes index data, not client ranking or externally joined prices. |

## Invariants and verification

* **Authority:** Bind cursor to tenant, caller scope, query, sort, direction, and view; reject mismatches; re-authorize every page (tokens never grant access). Mid-scan revocation of `D`: live browsing may omit it (disclosing per-page visibility; new grants behind cut stay unseen), whereas exact exports must abort.
* **Retry & progress:** Repeating `(20, B)` on `R` replays `C D` after lost reply (live reads drift; mutable cursors at `D` skip to `E F` unless prior cut/reply is kept; clients checkpoint post-apply). Bounded-scan empty pages must advance past rejected rows (`C D`) while keeping hidden sort keys private. Fixed sets terminate if steps consume input/buffers within retention; live ahead-insertions can stall completion, and exhausted live partitions can regain rows so cannot be permanently skipped.
* **Retention:** Shared history grows with churn; private copies cost per-scan space; ID-only lists lose old prices/deletions; session expiry and history GC expire independently; scan time `> retention` livelocks (extend retention or materialize export—newer revisions cannot recreate closing time).

### How to challenge the promise

| Intervention | Expected observation |
| --- | --- |
| Resume via another gateway after deleting B | Saved `(20, B)` reaches C; fresh lookup of B fails. |
| Drop reply after preparing C D | Replayable snapshot returns C D; verify client applied state separately. |
| Time out P before next candidate | Retryable failure keeps prior cut; on recovery, C precedes D. |
| Alter filter or pass another tenant's token | Reject mismatch without disclosing data; fresh authorized query works. |
| Evict last readable copy of R | Report view unavailable; never append a newer suffix to an audit. |

## When to keep it simpler

Return one bounded reply when max authorized size fits budget; use shallow offsets for page jumps with acceptable drift or fixed rank-addressable data; use live keysets for sequential browsing when boundary drift is acceptable; retain a shared view or export for audits (keep stateful cursors only when resumable cost pays off); build continuous mirrors via consistent list + watch ([Kubernetes](https://kubernetes.io/docs/reference/using-api/api-concepts/#retrieving-large-results-sets-in-chunks)) since price-order walks miss deletions. **Decisive audit check:** compare completed IDs **and prices** against one authorized read at `R`, including after replica switches (matching counts prove nothing).
