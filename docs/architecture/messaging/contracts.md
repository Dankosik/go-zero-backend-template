# Event identity, HTTP contracts and evolution

[Messaging guide](README.md) · [Delivery](delivery.md) · [ADR 004](../../decisions/004-contracts.md) · [ADR 007](../../decisions/007-release.md)

## Distinct identities

| Identity | Scope | Retry rule |
| --- | --- | --- |
| Request key (`K`) | One caller intent within an authorized operation | Keep through uncertainty |
| Draft ID | Business entity | Keep through edits and multiple events |
| Event ID (`E`) | One accepted occurrence | Allocate UUIDv7 once; keep across publish, delivery, repair |
| River job ID | Queue row | Stable across retries of that row |
| Job attempt | Single execution | May change on every claim |
| Stream sequence | Position in one stream generation | May change on republication or restore |
| Logical consumer (`S`) | One subscription's business effect | Stable across compatible releases and recovery |
| Durable name | Broker delivery progress | Keep on normal restart; recovery cursor may differ |
| Provider key | External operation | Reuse while provider supports safe repetition |
| Trace ID | Diagnosis | May change between attempts |
| Causation ID | Decision causing a new fact | Stable for repeats of that derived fact |

Workflow correlation IDs join distinct events/provider calls; reservation IDs target a specific release. Neither replaces `E`—every new accepted fact allocates a fresh `E`.

## HTTP outcomes for Orders

Callers persist `K` pre-send and reuse it across retries/intermediaries; a deliberate second purchase with identical terms needs a new `K`. Enforce uniqueness on `(tenant_id, principal_id, operation, idempotency_key)` (omit tenant only if unscoped). Authorize principal and operation before reading protected bodies, enforce size/input limits, and check resource access before disclosing saved outcomes or conflicts.

Compare normalized product, quantity, expected minor-unit amount, currency, offer revision, and meaningful conditions under the saved comparison version—distinguishing missing vs explicit zero and excluding transport metadata, trace, replica, and retry time (raw JSON equality cannot define intent). Equal replay returns the original `201`, draft ID, versioned response fields, and business values even post-edit/expiry (a separate read serves current state). This fixture binds accepted drafts only; stale-price refusals, validation errors, and transient errors leave `K` free unless a product explicitly stores final refusals.

HTTP promises **semantic equality** with a saved representation version: [PostgreSQL JSONB](https://www.postgresql.org/docs/18/datatype-json.html) may reformat/reorder keys (byte equality requires storing raw body/headers; event redelivery always keeps exact Protobuf bytes). References: [Orders](../../../examples/messaging/orders/README.md), [request study](../../patterns/research/request-idempotency.md), [Amazon idempotent APIs](https://aws.amazon.com/builders-library/making-retries-safe-with-idempotent-APIs/).

[web.OutcomeUnknown](../../../internal/platform/web/json.go) handles uncertain commits; the [Orders handler](../../../examples/messaging/orders/internal/handler/draft.go) owns the remaining mappings (`web` provides separate `InProgress` and `VersionConflict` writers; Notes keeps its own mapping):

| Evidence | HTTP & problem code | Caller action |
| --- | --- | --- |
| Missing, repeated, or malformed key | `400 invalid_request` | Fix request |
| `K` bound to different terms | `422 idempotency_payload_mismatch` | Resolve earlier intent without disclosing contents; use new `K` only for new intent |
| Same intent verifiably in progress, early return | `409 idempotency_in_progress` | Back off and retry `K` |
| Stale expected entity revision | `409 version_conflict` | Re-read and decide again |
| Commit outcome uncertain (incl. post-dispatch deadline) | `500 outcome_unknown` | Reconcile only original op and `K` |
| Dependency unavailable pre-acceptance | `503 dependency_unavailable` | Retry same intent within budget |
| Deadline with proven absence of commit | `504 timeout` | Retry same intent where allowed |

* **Header format:** Follow [IETF draft-09](https://datatracker.ietf.org/doc/html/draft-ietf-httpapi-idempotency-key-header-09) for mismatch vs in-progress. Fixture requires one Structured Field String containing a nonzero UUID, e.g. `Idempotency-Key: "30000000-0000-4000-8000-000000000001"` (UUID is local). A generic lock timeout alone cannot prove the same intent is running—prefer waiting within budget over `409 idempotency_in_progress`.
* **Two-replica race:** Concurrent misses may both call Catalog (distributed read locks add no write safety); first arrival can lose on rollback. Under [PostgreSQL Read Committed](https://www.postgresql.org/docs/18/transaction-iso.html), `ON CONFLICT DO NOTHING` can hit a row invisible to the insert snapshot—`SELECT` the winner in a **subsequent statement**, compare intent, and roll back the loser's empty tx. Lock timeout or missing row remains retryable/unresolved under `K`.
* **Catalog outage & price snapshot:** Look up `K` locally before peers or new-work quotas; call Catalog outside the DB tx only if budget remains to persist/reply; on Catalog error, one extra local lookup within budget may find a concurrent winner. Keep mixed replay/write routes live during peer outages by bounding concurrent Catalog calls instead of a route-wide breaker ([rpcclient](../../../internal/platform/peer/rpcclient/client.go) dials nonblocking, disables retries, reserves caller time; never copy [Quotes peer readiness](../../../examples/rpc/quotes/internal/svc/servicecontext.go)). If Catalog returns price `100` at rev `7`, changes to `110` at rev `8`, and Orders commits `100`, the draft keeps that snapshot; current-at-commit pricing needs a binding Catalog quote or Catalog participation—local revisions cannot validate remote prices ([optimistic locking](../../patterns/research/optimistic-locking.md#when-another-service-owns-the-price)).
* **Lost `COMMIT` reply & retry horizon:** Classify abort, transient error, and unknown outcome via [pgx tx contract](https://github.com/jackc/pgx/blob/v5.13.0/tx.go) and adapter constraint names. On uncertainty, reauthorize and query `K` over a fresh primary connection (a miss can race an in-flight commit; re-enter only under `K`; never invent a key, trust cache, or treat a lagging replica as abort). Deadlines alone cannot convert unknown commits to `504`. After history loss, stop auto-reconstruction and [reconcile](recovery.md). Set a retry horizon before deleting receipts—forgetting `K` turns a late retry into a fresh purchase, requiring a domain uniqueness backstop or explicit reconciliation beyond the window.

## First wire fixture

[Orders adapter](../../../examples/messaging/internal/drafted/drafted.go) publishes `OrderDrafted` to `ORDERS`. Producers own type, schema, allowed subjects, and semantics; omit buyer PII unless required.

| Field | Required representation |
| --- | --- |
| NATS subject | `orders.drafted.v1` |
| `Nats-Msg-Id` & `ce-id` | Identical canonical UUIDv7 |
| `ce-specversion` | `1.0` |
| `ce-source` | `urn:example:orders` |
| `ce-type` | `example.orders.drafted.v1` |
| `ce-subject` | Draft ID (matches payload draft ID) |
| `ce-time` | UTC RFC 3339, 6 fractional digits + `Z` for new producers; raw value retained |
| `ce-dataschema` | `urn:example:orders:drafted:v1` |
| `ce-datacontenttype` | `application/protobuf` |
| `ce-entityrevision` | Required, `1` for new draft |
| `traceparent` | Separate validated attempt context |
| Body | Original binary Protobuf bytes |

[OrderDrafted](../../../examples/messaging/api/events/orders/events/v1/order_drafted.proto) uses `optional` scalars to separate absence from zero; the adapter requires all fields: canonical nonzero UUIDs, positive `int32` quantity, positive `int64` Catalog offer revision (Catalog-owned; entity revision is Orders-owned), and nonnegative `int64` USD cents (`0` valid). Draft creation omits `ce-causationid`; derived events supply their cause's UUIDv7. The [binary event profile](../../../internal/platform/event/README.md) validates envelopes independently of typed checks; run [retained event fixtures](../../../tests/compatibility/events/README.md) before changes.

* **CloudEvents 1.0.2 vs 1.0.3 draft & `nats.go` proof:** [CloudEvents 1.0.2 NATS binding](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/nats-protocol-binding.md) specifies structured mode only; binary mode follows [pinned 1.0.3 draft `49337f2c`](https://github.com/cloudevents/spec/blob/49337f2c280fc6305844d5bcab37b127de5b8383/cloudevents/bindings/nats-protocol-binding.md)—treat interop as a versioned template profile until cross-client fixtures pass. Because the draft treats header names case-insensitively while [`nats.go v1.56.0` `Header`](https://github.com/nats-io/nats.go/blob/v1.56.0/nats.go#L4663-L4697) preserves spelling, uses case-sensitive lookup, and `Get` returns only the first value: emit exact spellings, inspect all keys/values for duplicates or case collisions (`ce-id` + `Ce-Id`), reject conflicting modes or unsupported required semantics, pin printable values / percent encoding / quoted strings / single-pass decode (spaces, quotes, `%`, UTF-8, invalid forms), and verify subject ownership separately from `ce-source`.

## Preserve time and header evidence

Truncate new producer UTC timestamps to microseconds once pre-persistence (`2026-12-20T12:30:45.123456Z`) and store raw wire `ce-time` in immutable attributes or `ce_time_raw` (optional typed column for queries). Because [PostgreSQL 18 timestamps](https://www.postgresql.org/docs/18/datatype-datetime.html) have microsecond precision, reformatting turns valid redeliveries of older nanosecond spellings into false conflicts or collapses distinct spellings. Retain old spellings verbatim on retry/redrive and compare raw strings even when parsed instants match.

Never flatten unvalidated headers to one string per key or a JSONB object (duplicate keys lose data). Preserve all client-visible spellings and repeated values as a multivalue map or pair sequence, recording exposed bytes and retrieval coordinates for undecodable deliveries ([quarantine](recovery.md#retain-the-originals)).

## Stored publication

Persist required publications in typed River job `publish_event_v1` (envelope version independent of payload schema; see [outbox](../../../internal/platform/outbox/README.md)):

```text
PublishEventV1
    envelope_version
    destination
    event_id
    subject
    immutable_attributes
    payload_base64
    payload_sha256
    approved_traceparent
```

* **Destination binding:** Persist `destination` (e.g. `ORDERS`) with `subject` on commit and retain versioned mappings for logical destinations. A new default stream must never silently reroute retained jobs—hold unavailable/disallowed targets for authorized routing migration and validate allowed destinations before every publish.
* **Non-canonical Protobuf & digest limit:** Encode once inside the winning tx as base64 in JSONB; never rebuild from current domain state because [Protobuf serialization is not canonical](https://protobuf.dev/programming-guides/serialization-not-canonical/) and state changes. Duplicate equality compares subject, every immutable attribute, and SHA-256 of original bytes (excluding attempts, delivery details, trace context). Restrict job-argument updates and store independent control data with the accepted decision: a digest alongside a modifiable body cannot prove authenticity against an actor who can edit both.

## Out-of-order delivery

Revision 2 can publish before revision 1; UUID time, job IDs, timestamps, tx start order, and broker sequences do not establish commit order.

| Subscriber | Decision |
| --- | --- |
| Independent audit | Append each new fact once |
| Complete state snapshot | Newer revision supersedes older only if intermediate effects are dispensable |
| Sequential state machine | Check legal transition and expected revision in effect tx |
| Inventory | Check exact reservation and state |
| Strict publication order | Reopen relay design if receiver cannot repair gaps |

For contiguous history: accept `current + 1`; for `revision <= current`, prove prior outcome or safe obsolescence (conflicting fact on same revision → investigate); for `revision > current + 1`, park original event, cause, and expected predecessor durably **separate from applied Inbox receipts** before ACK, holding affected successors while unrelated entities proceed. After fetching predecessors or authoritative state, recheck transition and atomically commit Inbox row, effect, and parked-record closure (reconstruct parked work on restart). Unrepairable missing history invalidates independent delivery for that subscriber.

## Mixed releases

Track wire schemas, River kinds/args, and storage migrations independently. Enforce Buf lint and `FILE` compatibility, reserve removed field numbers/names, keep older request equality rules, and test current readers on [retained local fixtures](../../../tests/compatibility/messaging/README.md) (unknown fields, missing values, changed defaults); deployment owners test actual overlapping versions.

1. Expand storage with additive migrations.
2. Deploy compatible subscribers and recovery readers.
3. Upgrade every eligible River maintenance leader, then job executors.
4. Prove handling of retained messages, delayed jobs, and quarantine copies.
5. Enable writers of new formats (incompatible semantics require new subject/type, e.g. `orders.drafted.v2`).
6. Retire old readers only after backlog, rollback, restore, redrive, and public contract horizons close.

**Dual publication & rollback.** Dual-publishing one fact under two new IDs applies it twice to a subscriber of both subjects—agree a cutover boundary, separate subscriptions, or domain operation key first, and avoid permanent dual writes. Roll back only while prior binaries understand all stored state and obligations; otherwise fence writers and repair forward.
