# Request idempotency

[Pattern catalog](../README.md) · [Service policy](../../../internal/platform/idempotency/README.md) · [Invitations](../../../examples/invitations/README.md) · [Orders](../../../examples/messaging/orders/README.md) · [Payments](../../../examples/payments/README.md)

Architectural study · 2026-12-16

**Assign one idempotency key (`K`) per logical operation and reuse it on every attempt.** The effect owner binds `K` to authorized caller, terms, and outcome in a decision every replica can recover. On a lost draft-order reply, the request may be unreceived, rolled back, running, or committed: abandoning risks loss, a new key risks duplicates, and content matching merges independent day-pass purchases.

Sequences below are hypothetical; stateless [quote/rate APIs](../../contracts/foundation.md) need no keys, while durable receipts live in [`internal/platform/idempotency`](../../../internal/platform/idempotency/README.md), [Invitations](../../../examples/invitations/README.md), [Orders](../../../examples/messaging/orders/README.md), [Payments](../../../examples/payments/README.md), and [`tests/messaging/database/platform_boundary_test.go`](../../../tests/messaging/database/platform_boundary_test.go).

## Foundations and three promises

* **RPC silence:** Birrell & Nelson’s call ID suppresses retransmissions, yet communication exceptions leave `0` or `1` invocations ([CSL-83-7, 1983, pp. 11–13](https://bitsavers.trailing-edge.com/pdf/xerox/parc/techReports/CSL-83-7_Implementing_Remote_Procedure_Calls.pdf#page=13)).
* **End-to-end:** Sequence numbers suppress lost-ACK duplicates ([OSTEP v1.10](https://pages.cs.wisc.edu/~remzi/OSTEP/) [§48.3](https://pages.cs.wisc.edu/~remzi/OSTEP/dist-intro.pdf#page=7)), but restarted apps emit fresh messages for the same unfinished intent that perfect transport delivers twice ([Saltzer, Reed & Clark 1984, p. 6](https://web.mit.edu/saltzer/www/publications/endtoend/endtoend.pdf#page=6)).
* **HTTP:** [RFC 9110 §9.2.2](https://www.rfc-editor.org/rfc/rfc9110.html#section-9.2.2) defines idempotency by intended effect (logs/replies/metadata may differ) and forbids proxy auto-retries of non-idempotent requests.

| Promise | Lost reply post-commit | Reference / trade-off |
| --- | --- | --- |
| **Equivalent effect** | One draft exists; “already exists” leaves creator ambiguous. | Holds for NFS offset writes without rival writers; fails on `mkdir` retries ([OSTEP §49.7](https://pages.cs.wisc.edu/~remzi/OSTEP/dist-nfs.pdf#page=9)). |
| **Equivalent outcome** | Identifies draft 81; may return current state (even cancelled). | Permitted by [AIP-155](https://google.aip.dev/155#stale-success-responses) and [AWS/Featonby](https://aws.amazon.com/builders-library/making-retries-safe-with-idempotent-APIs/). |
| **Historical replay** | Returns original ID + price snapshot; separate read gives live state. | Favored by Geewax ([*API Design Patterns*, Jun 2021](https://www.manning.com/books/api-design-patterns), [ch. 26 §§26.3.2–4](https://livebook.manning.com/book/api-design-patterns/chapter-26), [replay](https://livebook.manning.com/book/api-design-patterns/chapter-26/39)) and Helland ([CIDR 2007](https://www.cidrdb.org/cidr2007/papers/cidr07p15.pdf#page=8)): receiver never knows if sender saw reply. Separates receipt (disputes) from live resource (gate check). |

## Scope, fingerprint, linearization, and policy

* **Client key vs. server handle:** Client persists `K` pre-send (reused on double-click/restart; fresh key for second purchase; intermediary keeps identity, `K`, and terms). Nottingham’s expired 2005 [*POST Once Exactly* §§2–3](https://datatracker.ietf.org/doc/html/draft-nottingham-http-poe-00) pre-allocates a single-use server handle; handles returned only in lost replies cannot recover them.
* **Scope & equality:** Re-authorize every attempt; scope `K` to the business principal surviving handoff (merchant + buyer + action; credential renewal preserves scope, personal worker keys break failover). Bind `K` to a semantic [request fingerprint](https://livebook.manning.com/book/api-design-patterns/chapter-26/45) (product, date, quantity, amount, currency), ignoring trace metadata and separating missing price from explicit `0`. Never use the fingerprint alone as identity (merges distinct drafts; turns edits into new orders). Preserve omitted-field defaults across rolling upgrades; store only fields required by the promise to bound sensitive-data retention.
* **Linearization point:** Competing replicas A and B may query Catalog on a miss, but **only one commits against an unused scoped key** — the *linearization point* ([Herlihy & Wing 1990 §1.2](https://www.cs.columbia.edu/~wing/publications/HerlihyWing90.pdf#page=2); first arrival can lose). Splitting receipt and draft creates orphans; local locks cannot exclude B; stale reads never authorize writes. On A’s lost reply, B replays draft 81 even with Catalog offline or prices changed (zero extra drafts/events). [RIFL (Lee et al., SOSP 2015 §§2–4)](https://web.stanford.edu/~ouster/cgi-bin/papers/rifl.pdf#page=3) commits completion records with mutations and moves them with the object.

Authorize access **before** revealing results, pending state, or conflicts ([AIP-211](https://google.aip.dev/211)). [IETF draft-09 §§2.4–2.7](https://www.ietf.org/archive/id/draft-ietf-httpapi-idempotency-key-header-09.txt) ([proposal](https://datatracker.ietf.org/doc/draft-ietf-httpapi-idempotency-key-header/)) leaves fingerprinting optional and recommends separate mismatch vs. overlap errors; collapsing both still requires signaling whether waiting helps.

| Owner evidence | Response / next step |
| --- | --- |
| Same key, different terms | Reject conflict; keep original binding private/unchanged; resolve first intent before correcting. |
| Matching attempt running | Wait inside short budget (uses capacity) or return pending (shifts backoff). |
| Pre-admission error / confirmed rollback (no remote effect) | No effect; fix cause and retry unchanged intent if allowed. |
| Recorded final business refusal | Replay refusal; later availability cannot silently turn it into a purchase. |
| Replica A lost commit ACK | Resolve `K` via authoritative store; if unreachable, report uncertainty and pause rival work. |
| Permission narrowed post-accept | Withhold receipt (denial says nothing about prior success). |
| History may have expired | Stop blind retries; reconcile before risking a new effect. |

## When the payment provider has already acted

After reservation, Payments commits intent, provider-call obligation, and separate charge ref `P` together (redelivered reservations map to that intent). If worker A’s reply disappears post-charge, local state matches a pre-send crash; replaying draft 81 settles neither because the provider owns the missing fact. Worker B queries by `P`:

* **Confirmed success:** Close obligation once; racing callbacks converge on the same outcome/event; investigate contradictions.
* **No answer:** Retry only within provider’s continuing dedup window for `P` (local timeouts never renew it); past expiry, hold unresolved and reconcile/escalate.
* **No matching record:** May be stale read or precede A’s delayed request; unprotected replacement requires proof the first charge did not happen **and can no longer happen**.

Without provider dedup or outcome inquiry, automatic recovery cannot ensure both completion and single charge (declaring failure risks releasing paid stock; refunds need their own key).

**Takeover & fencing:** Long calls use an expiring claim + commit-time ownership fencing ([Kleppmann](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html)) blocking paused worker A. Takeover changes worker authority, **never `P`** (fresh `P` risks double charge; local fencing cannot recall in-flight calls). Implemented in [`examples/payments`](../../../examples/payments/README.md).

## Production contracts and reports

| System & source | Observed mechanism / metric | Transferable boundary / limit |
| --- | --- | --- |
| **Stripe v1/v2** ([v1](https://docs.stripe.com/api/idempotent_requests), [500](https://docs.stripe.com/error-low-level#server-errors), [POST](https://docs.stripe.com/error-low-level#post-requests), [v2](https://docs.stripe.com/api-v2-overview#idempotency), Leach [2017](https://stripe.com/blog/idempotency), [2021](https://brandur.org/fragments/idempotency-keys-crunchy), [Rocket Rides](https://brandur.org/idempotency-keys)) | **v1 (`>=24h`):** Replays first saved reply incl. HTTP `500` (retry safety unprovable); mismatch errors; pre-exec errors unstored; incident recovery may still create objects/webhooks under saved `500`. **v2 (`30d`):** Key+API+account/sandbox; preserves succeeded work, may retry failed/partial work. | Past `24h` (v1), stop retrying old or new keys and reconcile. Rocket Rides is caller-side phased design (separate charge key), not proof of Stripe internals. |
| **Crunchy Bridge** ([docs](https://docs.crunchybridge.com/api-concepts/idempotency), Leach [2021](https://brandur.org/fragments/idempotency-keys-crunchy)) | Replays creates; `500` retryable (single DB tx covers API); overlap & mismatch both conflict; `1h` window. | Delayed deletion let overnight reuse succeed accidentally — yesterday’s replay guarantees nothing today. |
| **Airbnb Orpheus** (Chew & Khisti [2019](https://medium.com/airbnb-engineering/avoiding-double-payments-in-a-distributed-payments-system-2981f6b070bb)) | Pre-saved key; records request, calls peer outside tx, commits result in tx 2; authoritative peer reads (avoiding replica lag); expiring leases (`> call timeout`) + retry cap. | Lease `> timeout` reduces overlap without proving delayed call stopped; omits processor stale-attempt rejection (duplicate sequence illustrative). |
| **Shopify** (Jefferson [2019](https://shopify.engineering/building-resilient-graphql-apis-using-idempotency), Kapadia [2022](https://shopify.engineering/technology-behind-navigating-recurring-payments-india), de Water [2022 §§6–7](https://shopify.engineering/building-resilient-payment-systems), [Admin API](https://shopify.dev/docs/apps/build/apis/graphql-admin/implementing-idempotency#how-idempotency-protection-is-implemented-on-the-server-side)) | Internal Payment Service blocks overlap by client+key, stores replies or named checkpoints (deploys read old checkpoints); Kapadia: order dedup didn’t cap payments/order; de Water: partner balance/charge/refund recon; Admin API (`24h`, separate API) returns *inactive* on activate retry post-deactivate. | Request history guides next attempt; reconciliation verifies cross-owner state; Admin API prevents retries undoing intervening edits. |
| **Amazon EC2** ([idempotency](https://docs.aws.amazon.com/ec2/latest/devguide/ec2-api-idempotency.html), [Describe](https://docs.aws.amazon.com/AWSEC2/latest/APIReference/API_DescribeInstances.html), [consistency](https://docs.aws.amazon.com/ec2/latest/devguide/eventual-consistency.html), Featonby [AWS](https://aws.amazon.com/builders-library/making-retries-safe-with-idempotent-APIs/)) | Zonal if zone/subnet set, else regional; mismatch fails; simulated retries return same ID with live state (`pending->running->terminated`); kept instance lifetime + unspecified grace. | Changing placement can authorize a second launch with same token; immediate `DescribeInstances` can miss committed launch. |
| **Adyen** ([docs](https://docs.adyen.com/development-resources/api-idempotency)) | Company-scoped `7–14d` keys; simultaneous regional endpoints lack cross-region protection; downgraded credentials can still read old replies via known keys. | Dedup and current read authz are separate; documented outage fallback (omitting key) drops dedup. |
| **GCP LRO** ([create](https://docs.cloud.google.com/managed-spark/docs/reference/rest/v1/projects.regions.clusters/create), [get](https://docs.cloud.google.com/managed-spark/docs/reference/rest/v1/projects.regions.operations/get)) | Repeated request ID returns original LRO handle; caller polls progress. | Recovering acceptance deduplicates creation without proving cluster readiness. |
| **SQS FIFO** ([SendMessage](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_SendMessage.html)) | Deduplicates matching sends for `5m`. | Protects enqueue only; post-commit lost consumer ACK still needs [Transactional Inbox](transactional-inbox.md). |
| **DynamoDB** ([TransactWrite](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_TransactWriteItems.html), [tx APIs](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/transaction-apis.html), Idziorek [ATC 2023 §3](https://www.usenix.org/system/files/atc23-idziorek.pdf#page=7)) | `10m` token window post-completion; mismatch errors; active tx conflicts; replay capacity may report reads vs. writes. Durable coordinator records + recovery managers permit overlapping coordinators since storage ignores duplicate writes. | Participant idempotency differs from worker fencing; paper omits token-to-tx mapping and internal deletion schedule. |

## Three clocks, safety, and progress

* **Attempt deadline:** Caller stop time (proves nothing about commit).
* **Ownership period:** Lease expiry allows takeover (proves nothing about prior dispatch).
* **Recognition period:** Window recognizing `K`/`P` across delays, offline clients, operator retries, and recovery (per-owner clock; pre-expiry sends can arrive post-expiry; keep unresolved obligations recoverable post-replay).

Post-erasure, old keys look fresh. Eviction alternatives retain a timestamp bound rejecting older messages as possible duplicates ([Liskov, Shrira & Wroclawski 1991, fig. 1](https://groups.csail.mit.edu/ana/Publications/PubPDFs/Efficient%20At-Most-Once%20Messages%20Based%20on%20Synchronized%20Clocks.pdf#page=5) — skew assumptions cost perf and reject delayed valid requests) or use ACKs + client leases ([RIFL](https://web.stanford.edu/~ouster/cgi-bin/papers/rifl.pdf#page=4)); neither recreates erased receipts.

* **Safety:** At most one committed effect/scoped intent, no conflicting substitution, no unauthorized disclosure across failover, upgrades, and restores (restoring drafts without receipts reopens decisions — reconcile first).
* **Progress:** Bound retries, assign recovery owners, ensure eventual store access/visibility. [RIFL §9](https://web.stanford.edu/~ouster/cgi-bin/papers/rifl.pdf#page=14) limits exactly-once on client state loss; absent evidence, safety leaves work pending indefinitely.

## Choosing the smallest sufficient guarantee

| Approach | Use when | Remaining question |
| --- | --- | --- |
| **Resource identity** | Caller names object pre-create or allows one irreversible transition; [RFC 9110 §13.1.1](https://www.rfc-editor.org/rfc/rfc9110.html#section-13.1.1) guards intervening edits. | [Did this call change it?](optimistic-locking.md#who-decides-after-a-conflict) Can delete + reuse admit a stale create? |
| **Operation identity** | Identical purchases are distinct, owner assigns ID, or original receipt matters. | Can caller keep one key/decision? Fresh keys still duplicate. |
| **Inquiry / recon** | Attributable record exists + caller can wait; match avoids rewriting. | Locatable without lost reply? Does absence exclude future commit? |

Hybrids compose: [Stripe PaymentIntent](https://docs.stripe.com/payments/payment-intents) ([API](https://docs.stripe.com/api/payment_intents)) uses a key to create once, caps one successful charge per PaymentIntent (distinct objects have distinct caps), and exposes progress via query. Unique-set additions (favorites) need no history.

**Verified in repo:** [Orders](../../../examples/messaging/orders/README.md), [Invitations](../../../examples/invitations/README.md), [Payments](../../../examples/payments/README.md), and [`tests/messaging/database/platform_boundary_test.go`](../../../tests/messaging/database/platform_boundary_test.go) test lost commits, changed terms, revoked access, replica-B replay with Catalog down (one publication obligation), and distinct drafts under new keys.
