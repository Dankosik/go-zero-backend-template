# Cursor pagination

[Pattern catalog](../README.md) · [Contract ownership](../../../docs/decisions/004-contracts.md) · [Verification plan](../../../tests/README.md)

Architectural study · 2026-12-16

**A live keyset continuation resumes after a saved key in the order the service sees on the next read.** A snapshot continuation also identifies a fixed view, so the client can recover the ordered result of one read for as long as that view remains available and access permits it.

Consider two readers of a price list. A shopper wants the next few offers and welcomes current prices. An auditor needs every offer at closing time, including the prices of offers removed since then. Both ask for the next page. Only the auditor needs the service to remember the past.

Splitting the reply limits the number of offers sent at once and lets the shopper stop early. Between requests a writer can commit, a replica can fall behind and permissions can change. The service now owes the caller a definition of **next** and a way to tell completion from lost state.

| What the caller needs to know | What the service must establish |
| --- | --- |
| Where do I resume? | A rank, a boundary in a specific order or the saved progress of a running query |
| Which changes can I see? | A new read on each page, a minimum acceptable revision or one exact view for the traversal |
| What may I still read? | The current authority to disclose each result, including a saved reply |
| How long can I pause? | Which tokens, query state and historical versions must survive until the next request |

The catalog, diagram and failure histories below are hypothetical. They describe a reference architecture. The [template roadmap](../../roadmap.md) lists the shop as future work.

## What the boundary means

Suppose the service sorts by increasing price, then by a permanent, globally unique offer ID in alphabetical order. Each offer occurs once. At the first read the order is **A 10, B 20, C 20, D 30, E 40, F 50**. The first page contains **A B**.

Price alone cannot describe this cut. Asking for prices above 20 loses C. Starting again at 20 repeats B and could keep returning the same tied group. The pair **(20, B)** distinguishes the two offers. C follows that pair even though it costs the same. Every participant must agree on both comparisons, including direction, precision, text ordering and where missing values belong.

Each row below starts again just after the same first page. The change happens once, then writes stop. Cells show **all remaining pages joined together**. The live offset skips two entries in the new list. The live keyset asks for entries strictly after the saved pair. The snapshot uses the original prices and membership throughout.

| Change before page two | Live offset | Live keyset | Retained snapshot |
| --- | --- | --- | --- |
| None | C D E F | C D E F | C D E F |
| Insert X at 15 | B C D E F | C D E F | C D E F |
| Insert X at 25 | C X D E F | C X D E F | C D E F |
| Delete B, the boundary offer | D E F | C D E F | C D E F |
| Delete C, still unread | D E F | D E F | C D E F |
| Raise B itself from 20 to 35 | D B E F | C D B E F | C D E F |
| Raise A from 10 to 35 | D A E F | C D A E F | C D E F |
| Lower D from 30 to 15 | B C E F | C E F | C D E F |
| Raise A to 35 and lower D to 15 | C A E F | C A E F | C D E F |

**What if the token names only B?** Deleting B leaves the meaning of **(20, B)** intact. A service that needs to look up B to recover its price has lost that information. Raising B to 35 exposes a subtler error. The lookup succeeds but resuming after **(35, B)** gives E F, silently skipping untouched C and D. The saved pair keeps both reachable, though B itself reappears.

In the last row the live keyset delivers **A 10, B 20 · C 20, A 35 · E 40, F 50**. The observed keys increase strictly. The count matches the catalog size. Yet the shopper sees A twice and misses D. Removing repeated IDs leaves five offers and no clue about the sixth. The service honored the live boundary on every page. It would have failed the auditor.

**Why a fixed view works.** In a finite, fixed total order, everything already returned forms an initial segment. The service takes the first page of the remaining suffix and advances past exactly those entries. By induction the pages are disjoint and their concatenation covers the list at exhaustion. This proof assumes one forward traversal, complete reads and stable eligibility. In a live order the boundary still separates keys, but a given offer can change sides.

Hal Berenson and colleagues define snapshot isolation around **one transaction** in [*A Critique of ANSI SQL Isolation Levels*, SIGMOD 1995, §4.2](https://15721.courses.cs.cmu.edu/spring2019/papers/02-transactions/p1-berenson.pdf#page=7). If each page starts a new transaction, each read can be internally consistent and the combined result can still be the last row above. The service must carry the same view across requests to reuse the proof.

## What crosses a request boundary

Every arrow is a design choice in this model. P and Q own disjoint sets of offers. The query service owns the meaning of the list. A retained read uses a common revision R that both partitions can serve. A live read asks each for its permitted current view. The optional state owner is needed only when the service keeps traversal state behind a handle.

~~~text
Client             Stateless gateway           Query service
  │  credentials, query,  │                          │
  │  token if any         │                          │
  │──────────────────────▶│  identity, query, token  │
  │                       │─────────────────────────▶│── check current access
  │                       │                          │── resolve position and view
  │                       │                          │
  │                       │                          ├── look up handle ───────▶ Cursor owner
  │                       │                          │◀── position, buffers ──── (optional)
  │                       │                          │
  │                       │                          ├── scope, cut, view ─────▶ P replicas
  │                       │                          │◀── ordered candidates ──  A C E
  │                       │                          ├── scope, cut, view ─────▶ Q replicas
  │                       │                          │◀── ordered candidates ──  B D F
  │                       │                          │
  │                       │                          │── merge, decide next cut
  │                       │                          ├── save if stateful ─────▶ Cursor owner
  │◀── page, next or end ─│◀── page, next or end ────│
  │  save progress        │                          │
~~~

1. **Start.** The gateway authenticates the request. The query service checks tenant and permissions, fixes the filter and order, and chooses the promised view before reading. For a snapshot, the data owners must agree on what R means and retain the necessary versions. The gateway keeps no traversal state.
2. **Merge.** P offers A then C. Q offers B then D. The service compares the heads, takes A, then compares C with B and takes B. It returns A B and a continuation. C and D may already have crossed the network. The client has received neither.
3. **Resume.** The client passes the continuation through any gateway. The service checks authority again, verifies that the continuation belongs to this traversal and asks both partitions for the suffix after **(20, B)**, at R if applicable. With no changes it returns C D, then E F on the next request. Once every input and buffer is exhausted the service signals completion. Any promised replay window determines when the owner can release the last page.

### The continuation contract

An external contract specifies which query may resume, what can change, which view applies, how to recognize the end, whether a retry can replay a page and how expiry is reported. The client might see a link, an opaque token or explicit sort values plus a view identifier. The service must recover the relevant state from the request, the continuation or a record it names.

Two contracts illustrate why the boundary rule matters. [Stripe’s v1 list API](https://docs.stripe.com/api/pagination) accepts an existing object ID. That tells clients what to send. It leaves open how Stripe handles a deleted anchor. In the [Relay Connections algorithm, §4.4](https://relay.dev/graphql/connections.htm#sec-Pagination-algorithm), the forward filter removes a prefix only if it finds the matching edge. Applying that rule literally to the live list after B disappears would return A C. This is a prediction from the specification.

[Google’s AIP-158](https://google.aip.dev/158#backwards-compatibility) explains why adding a page limit to an existing list can break clients without changing any existing fields. An old caller can mistake the first page for the whole collection. AIP-158 also permits changing page size while keeping the rest of the query fixed. That changes where the next page ends. It should leave the starting boundary intact.

| Internal strategy | What the next request needs | Where the cost falls |
| --- | --- | --- |
| Offset | A rank in the chosen result | Direct jumps are easy to express. Counting and discarding a long prefix can dominate repeated reads. A fixed view prevents rank drift. |
| Object lookup | An ID and a way to recover its position | A lookup saves the client from carrying sort values. A mutable or missing object needs an explicit recovery rule. |
| Keyset, also called seek | The full comparison boundary and which side to include | Ordered access can bypass the prefix. A new ranking may still require extensive scoring. A jump to page 500 needs a known boundary or extra work. |
| Suspended cursor | A handle to the running query and its buffered inputs | The owner can reuse work. It must route later requests back to that state or recover it after failure. |
| Materialized result | A handle and position in a saved sequence | Capturing the whole result pays for pages the caller may never read. The owner can release source versions once it has copied everything promised. |

These choices can coexist. A stateful cursor can store a keyset per partition. A self-contained token can name a historical revision whose data lives entirely on the servers. A handle to an iterator over changing input offers only the consistency of that input.

[RFC 8977 §2.4](https://www.rfc-editor.org/rfc/rfc8977.html#section-2.4) explicitly permits different methods behind one cursor. [Appendix C.3](https://www.rfc-editor.org/rfc/rfc8977.html#section-c.3) describes Registro.it’s **public test server** choosing keysets for default or unique sorts and offsets otherwise, checking the search terms on resume. The same interface supports both. A service promising stable enumeration would still break that promise by switching to live offsets that allow drift.

## Where a correct local read can lose an offer

Goetz Graefe describes why a parallel merge needs to keep records from different producers distinguishable in [*Volcano — An Extensible and Parallel Query Evaluation System*, 1994, p. 132](https://15721.courses.cs.cmu.edu/spring2016/papers/graefe-ieee1994.pdf#page=13). The following deductions apply that idea to a merge interrupted between requests.

**What may the service emit?** Before choosing the next offer it needs a candidate from every relevant input, proof that the input is exhausted, or a bound proving that nothing there can precede the choice. If P times out, returning B D from Q and advancing past D could strand both A and C. For a complete list, wait within the request budget or fail without advancing. A partial response needs a distinct promise and a way to revisit the gap.

**What may the service forget?** A single global cut suffices if all partitions can repeat the comparison against the promised view. The service can discard C and D and fetch them again. If sources expose only local continuations, saving just the positions *after fetching* C and D loses both offers. Save positions after the consumed part of each stream, or preserve unread candidates with the advanced positions. State then grows with the number of inputs and the amount read ahead. After repartitioning, the service must translate any affected positions so every logical range is still covered once, or reject the continuation.

**How much work buys two offers?** Since P and Q interleave, asking each for two eligible offers can transfer four to return two. With disjoint price ranges, the service might be able to skip Q altogether. With a sparse permission filter, finding even one eligible offer might require examining thousands. A seek avoids recounting an ordered prefix. Page size alone bounds neither the number of partitions contacted nor the work inside them.

### A replica answers successfully and the scan still fails

Suppose C was added after A and E, but before the first page. All prices and IDs now stay fixed.

1. The first reader of P sees A C E. The service emits A B and retains only the global cut. This is safe if P can reproduce its view.
2. The next gateway reaches a query replica that reads an older copy of P. That copy knows A and E but has yet to apply C. After B it offers E. Q offers D F. The merge correctly returns D E for those inputs.
3. P catches up. The client resumes after **(40, E)**. Only F qualifies. C was visible at the start and is visible at the end. No amount of waiting or retrying **after E** can recover it.

The first unsafe decision was accepting the older copy for a promise that included C. Remembering the last revision seen on each partition and requiring a read at least that recent prevents this regression. For the original snapshot, each participant must be able to read **exactly R**. A lagging replica can wait or yield to a suitable copy. If all copies have discarded R, the service must report loss of the view.

**What if the second copy is newer?** Douglas Terry and colleagues define monotonic reads in [*Session Guarantees for Weakly Consistent Replicated Data*, PDIS 1994, §3.2](https://pages.cs.wisc.edu/~remzi/Classes/739/Fall2018/Papers/bayou-sessions94.pdf#page=4). A later read must include the effects of writes already observed in the session. It can include more.

Suppose A rose to 35 and D fell to 15 **before** the shopper started. Page one reads old copies and returns A B. Page two reads current copies. The shopper again gets C A, then E F. No writer ran during the traversal and the reads moved only forward in time. A minimum revision cannot prevent this repeat and omission.

Even freezing each partition independently can give the auditor an impossible price list. Suppose those two changes commit together. Reading P before the commit and Q after it gives A at 10 and D at 15. Those prices never held together. Replaying that pair of local views perfectly would repeat the error.

James C. Corbett and colleagues give a concrete recovery protocol in [*Spanner: Google’s Globally-Distributed Database*, OSDI 2012, §4.1](https://www.usenix.org/system/files/conference/osdi12/osdi12-final-16.pdf#page=6). After a server failure a client can resume elsewhere with both the read timestamp and the read position. [Section 4.1.3](https://www.usenix.org/system/files/conference/osdi12/osdi12-final-16.pdf#page=7) explains how a replica knows which timestamps it can serve. The storage system must still retain the old versions. A gateway cannot create those guarantees by placing its wall-clock time in a token.

Even a perfectly current replica can miss a late commit. [Anthony Accomazzo’s Sequin account](https://blog.sequinstream.com/keyset-cursors-not-offsets-for-postgres-pagination/) works through keys assigned in one order and transactions committing in another. An earlier key can become visible after the reader has passed it. Capturing the maximum key at the start limits the range, but gives no proof that all earlier writes are visible or that unread rows will survive. An append-only scan needs a **closed prefix** for that proof, meaning no future write can appear inside it.

## Which advice applies to which workload?

**The client protocol.** JJ Geewax starts with a response too large to send at once in [*API Design Patterns*, Manning, June 2021 edition](https://www.manning.com/books/api-design-patterns), [ch. 21, “Pagination”](https://livebook.manning.com/book/api-design-patterns/chapter-21). The published preview includes the introduction and outline. The [version 6 preview, “Suggested rules”](https://livebook.manning.com/book/api-design-patterns/chapter-21/v-6/) explicitly allows live and snapshot views, treats page size as a ceiling and uses a token to indicate possible further work. Those specific rules come from the earlier preview.

**The access path.** Markus Winand examines repeated counting and ties in [*SQL Performance Explained*, free web edition, ch. 7, “Partial Results”](https://sql-performance-explained.com/), [§7.2, “Paging Through Results”](https://use-the-index-luke.com/sql/partial-results/fetch-next-page). His sales example extends the date with a unique sale ID in both the order and the comparison. His [argument for seek pagination](https://use-the-index-luke.com/no-offset) concerns an insertion shifting earlier ranks. The price example shows the limit of that stability. Existing keys can stay on their original sides even while the suffix gains X. Neither author establishes a historical view from a seek alone.

**Where the advice diverges.** Winand favors sequential navigation and accepts losing arbitrary page jumps. [Joe Nelson](https://www.citusdata.com/blog/2016/03/30/five-ways-to-paginate/) accepts offsets for shallow browsing when inconsistencies are tolerable. [Loffredo, Martinelli and Hollenbeck, RFC 8977 Appendix B.1](https://www.rfc-editor.org/rfc/rfc8977.html#section-b.1) explain that assembling a registry object from many sources can dwarf the cost of skipping. Their assumptions differ on depth, acceptable drift and which work dominates latency. For the auditor, even a cheap second page fails if it omits C.

**Bulk readers lose parallelism.** [Brandur Leach (2021)](https://brandur.org/fragments/offset-pagination) points out that a client can request several offsets at once. In a single cursor chain each request depends on its predecessor. He suggests splitting the search into independent ranges and warns about uneven distribution. A shopper reads sequentially. An export can use several workers, but they must cover disjoint ranges of the same view to reconstruct one report.

**Ranked search changes the cost question.** A score and ID define an order without providing a cheap way to find the next score. [Joel Mackenzie, Matthias Petri and Alistair Moffat, *Efficient query processing techniques for next-page retrieval*, 2022, §§3–5](https://link.springer.com/article/10.1007/s10791-021-09402-7) studied three text collections. Reusing candidates from the first search gave two approximate methods. Their exact method also revisited candidates. Computing extra pages up front wastes effort if most readers stop at page one. These experiments concern retrieval cost and ranking fidelity on the tested collections. They do not measure consistency during writes.

## What production services promise and retain

### Shopify lets the order change

**Contract.** An app follows temporary links from the [legacy REST Admin API](https://shopify.dev/docs/api/admin-rest/usage/pagination#limitations-and-considerations). Shopify warns that renaming a blog or page ordered by title can make it appear twice or disappear from the traversal. A new record can be missed. The service promises no snapshot.

**Engineering account.** In [“Pagination with Relative Cursors” (2019)](https://shopify.engineering/pagination-relative-cursors), Drew Martin describes how deep scans during catalog synchronization tied up connections shared with other shops. Shopify remembered the last sort value and unique ID and generated the links itself. A product’s sort value could even be an aggregate absent from its public fields.

Martin’s **test shop** held 14 million products. To skip ten products the offset took 6.54 ms and the composite seek took 6.64 ms. At a depth of 100,000 the figures were 2,221.60 ms and 6 ms. Those experimental timings illustrate the effect of depth in his setup. A faster traversal reduces the time available for concurrent writes but still gives the auditor no completeness guarantee.

### Slack can advance beyond what the client sees

**Contract.** Slack’s [user list](https://docs.slack.dev/reference/methods/users.list/) promises no particular order. Its [pagination guide](https://docs.slack.dev/apis/web-api/pagination/) tells clients to inspect the continuation even after a short page. The [conversation list](https://docs.slack.dev/reference/methods/conversations.list/#usage-info) applies filters after fetching a page. Of 20 candidates, 15 archived channels can leave five results with more still reachable.

**Engineering account.** In [“Evolving API Pagination at Slack” (2017, updated 2020)](https://slack.engineering/evolving-api-pagination-at-slack/), Michael Hahn describes the server decoding a returned user-list cursor to a user ID on the next request. He presents an encoded offset and a pair of positions for organization and team shards as possibilities. His account does not establish a deployed two-shard merge or the present token format.

**Transfer.** When filtering discards a candidate permanently for this query, the scan can advance past it. When a merge merely defers C to the next page, it must keep C reachable. The client cannot reconstruct either decision from the last displayed item.

### DynamoDB and Cosmos DB separate progress from consistency

**DynamoDB.** The [query contract](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_Query.html) allows filtering to remove every candidate from a page while returning the last evaluated key. The [scan contract](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_Scan.html) gives parallel workers separate segments. A worker resumes within the segment that issued its key. Even strong reads of individual items give no snapshot of the whole scan.

**Azure Cosmos DB.** Microsoft documents [query continuations](https://learn.microsoft.com/en-us/cosmos-db/query/pagination) that let a client resume server-side stateless execution. A separate [session token](https://learn.microsoft.com/en-us/azure/cosmos-db/consistency-levels#session-consistency) supplies a minimum version for a partition. A replica can answer with newer data. This illustrates the difference between the position after B, a lower bound on freshness and the exact revision the auditor needs. The public contract leaves the internal layout of the continuation open.

### Kubernetes keeps the collection revision

**Contract.** A [chunked list](https://kubernetes.io/docs/reference/using-api/api-concepts/#retrieving-large-results-sets-in-chunks) keeps the collection revision constant. The [Pod list reference](https://kubernetes.io/docs/reference/kubernetes-api/core/pod-v1/#get-list) promises the equivalent of one unbounded list with the same query. An empty filtered page can still carry a continuation.

**State and recovery.** The [API concepts guide](https://kubernetes.io/docs/reference/using-api/api-concepts/#semantics-for-get-and-list) describes a token carrying the revision and position. The server can use a cached snapshot or fall back to the backing store. [Marek Siarkowicz’s account of the v1.34 beta (2025)](https://kubernetes.io/blog/2025/09/09/kubernetes-v1-34-snapshottable-api-server-cache/) describes sharing references to objects across snapshots created on each update. Previously historical lists had to bypass the cache.

If the revision is gone, the [documented expiry response](https://kubernetes.io/docs/reference/kubernetes-api/core/pod-v1/#get-list) makes the choice visible. A client needing consistency starts over. A client willing to mix revisions can use the replacement token from the 410 response to continue at the next key in the latest snapshot. **The position survived the loss of the view.** This contract covers one collection. It gives no common revision for an arbitrary join of services.

### Elasticsearch separates a reader from a search

**Contract.** [Elasticsearch’s pagination guide](https://www.elastic.co/docs/reference/elasticsearch/rest-apis/paginate-search-results) warns that a refresh can change later pages and internal tie-breakers can differ across replicas. With a point-in-time reader, the client resubmits the unchanged query and sort, the last hit’s sort values including the reader-specific tie-breaker, and the latest reader ID. The scroll operation combines these responsibilities in a server-held search context that returns successive batches.

**Engineering account.** [Alexander Reelsen (2021)](https://www.elastic.co/blog/get-a-consistent-view-of-your-data-over-time-with-the-elasticsearch-point-in-time-reader) describes reader contexts on shards and shows why several queries can share a point-in-time view. The [reader lifetime documentation](https://www.elastic.co/docs/api/elasticsearch/operation/operation-open-point-in-time) explains how each search can extend the reader’s lifetime to cover the next pause. Old segments occupy disk and file handles after merging. Updates and deletes require memory to track which documents were visible.

**Transfer.** A retained reader fixes the searchable data. The client and query service still have to preserve the ranking rules. Freezing a search index alone cannot freeze prices fetched later from another service.

## What must remain true until the last page?

These are design judgments for the reference model.

**Authority and meaning.** Bind the continuation to the tenant, permitted caller scope, query, sort rules, direction and view. Reject incompatible substitutions. [Google’s AIP-158](https://google.aip.dev/158#opacity) requires opaque tokens and authorization on every request. Geewax’s earlier preview also allows a documented token format. The difference is whether clients may depend on the representation. Neither representation entitles the holder to read an offer.

If D becomes private after page one, a data snapshot may still contain D. Check current permission before releasing it. A browsing service can omit D and disclose that visibility is evaluated on each page. A new grant behind the cut can likewise go unseen. For an exact export, stop if the caller loses access to part of the promised result. Silently filtering would invalidate the completeness claim.

**Retry and ownership.** Suppose the service sends C D and the reply vanishes. Repeating the cut after B against the same view, scope and page size can reproduce C D. A live read can differ. A mutable cursor that already advanced to D may give the retry E F. If replay matters, the owner needs a recoverable prior position or a saved reply tied to the request. The client records completion only after accepting the page. A crash between applying a page and saving progress can repeat its effects even with a perfect snapshot.

**Progress.** Suppose the service can examine two offers per request. After A B it examines C D and rejects both under a fixed filter. It should return an empty page with enough state to reach E F on the next request. Reusing B as the only position would repeat C D forever. Keep hidden sort values private even when the service needs them to advance. The client follows the continuation until the service signals exhaustion.

For a finite fixed set, each new step must consume input or deliver buffered results. Termination also depends on responsive inputs, a client that keeps requesting pages and sufficient retention. A live stream of insertions ahead of the reader can prevent completion. An input that was exhausted on the previous live read can acquire new offers. Skipping that partition permanently would silently exclude them.

**Retention and recovery.** Shared history costs more as changes accumulate. Holding private results costs space per traversal. Saving only an ordered list of IDs fixes membership and order but cannot reconstruct an old price or a deleted record. A cursor can expire because its owner reclaimed an idle session even while the history still exists. Conversely a readable token can name history the data owners have already reclaimed.

If a scan regularly takes longer than history survives, repeated restarts can run forever. The auditor needs a longer retention window or a separately preserved export. Restarting at a newer revision cannot recreate closing time.

### How to challenge the promise

| Intervention in the reference model | What the caller should observe |
| --- | --- |
| Resume through a different gateway after B is deleted | The saved pair still reaches C. Requiring a fresh lookup of B would fail this check. |
| Lose the reply after the service prepares C D | A replayable snapshot returns C D again. Check the client’s applied results separately. |
| Let P time out before it supplies its next candidate | Preserve the earlier position on a retryable failure. With P restored, C still precedes D. |
| Change the filter or present another tenant’s token | Reject the mismatch without disclosing saved results. A fresh authorized query still works. |
| Remove the last readable copy of R | Report that the view is unavailable. The caller must not append a newer suffix to the audit report. |

## When to keep it simpler

* Return one bounded reply when the largest authorized result fits the request budget.
* Use shallow offsets when users need page jumps and tolerate drift, or when the result is already fixed and cheap to address by rank.
* Use a live keyset for sequential browsing when current values matter and the caller accepts movement across the boundary.
* Retain a common view or a complete result for a reproducible report. Keep a server cursor when resuming expensive work justifies its lifetime and recovery obligations.
* For a continuously maintained mirror, start with a consistent list and follow changes from its revision, including deletions. The [Kubernetes list and watch sequence](https://kubernetes.io/docs/reference/using-api/api-concepts/#retrieving-large-results-sets-in-chunks) illustrates that handoff. Repeated walks in price order cannot tell a mirror which earlier offers disappeared.

**Evidence limits.** The service accounts establish particular mechanisms at publication time. They leave open the actual lifetime under load, the behavior of a particular deployment during failover and the cost of retaining this hypothetical catalog. The decisive check for the auditor is to compare the completed sequence of IDs **and prices** with a single authorized read at the promised revision, including after replica changes. A matching count cannot establish that result.
