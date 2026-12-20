# Event identity, serialization and evolution

[Stage 4 guide](README.md) · [Event owner contract](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/api/events/README.md) · [ADR 004](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/decisions/004-contracts.md) · [ADR 007](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/decisions/007-release.md)

## Distinct identities

| Identity | Scope | Retry rule |
| --- | --- | --- |
| Request key | One caller intent within an authorized operation | Keep through uncertainty |
| Draft ID | Business entity | Keep through edits and multiple events |
| Event ID | One accepted occurrence | Allocate UUIDv7 once. Keep across publication, delivery and repair |
| River job ID | Queue row | Stable when retrying that row |
| Job attempt | Execution | May change for every claim |
| Stream sequence | Position in one stream generation | May change on republication or restore |
| Logical consumer | One subscription's business effect | Stable across compatible releases and recovery |
| Durable name | Broker delivery progress | Keep on normal restart. A recovery cursor may differ |
| Provider key | External operation | Reuse while the provider supports safe repetition |
| Trace ID | Diagnosis | May change between attempts |
| Causation ID | Decision that caused a new fact | Stable for repeats of the derived fact |

A workflow correlation ID can join distinct events and provider operations. A reservation ID names the exact reservation a release may affect. Neither replaces an event ID. A new accepted fact receives a fresh ID.

## First wire fixture

The [disposable Orders adapter](../../../tests/adoption/testdata/messaging/internal/drafted/drafted.go) publishes to `ORDERS`. The producer owns the type, schema, permitted subjects and occurrence semantics. Keep the buyer out unless a subscriber needs that data.

| Field | Required representation |
| --- | --- |
| NATS subject | `orders.drafted.v1` |
| `Nats-Msg-Id` and `ce-id` | Identical canonical UUIDv7 |
| `ce-specversion` | `1.0` |
| `ce-source` | `urn:example:orders` |
| `ce-type` | `example.orders.drafted.v1` |
| `ce-subject` | Draft ID, equal to the typed payload's draft ID |
| `ce-time` | Business occurrence in UTC, RFC 3339 with six fractional digits and Z for new producers. Retain the original value for comparison |
| `ce-dataschema` | `urn:example:orders:drafted:v1` |
| `ce-datacontenttype` | `application/protobuf` |
| `ce-entityrevision` | Required and equal to `1` for a new draft |
| `traceparent` | Separate validated attempt context |
| Body | Original binary Protobuf data |

The [OrderDrafted schema](../../../tests/adoption/testdata/messaging/api/events/orders/events/v1/order_drafted.proto) uses optional scalar fields to distinguish absence from zero. The adapter requires every field. Both IDs are canonical nonzero UUIDs. Quantity is a positive int32, the Catalog offer revision is a positive int64 and the amount is a nonnegative int64 in USD cents. An explicit zero amount is valid. The offer revision belongs to Catalog. A draft's entity revision belongs to Orders. A draft creation has no `ce-causationid`. Derived events can supply the distinct UUIDv7 of their cause.

The [binary profile](../../../internal/platform/event/README.md) validates the envelope separately from the service's typed checks. Run the [retained examples](../../../tests/compatibility/events/README.md) to challenge both readers before changing the profile.

The released [CloudEvents 1.0.2 NATS binding](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/nats-protocol-binding.md) describes structured mode. The project's binary mapping follows a [pinned 1.0.3 working draft](https://github.com/cloudevents/spec/blob/49337f2c280fc6305844d5bcab37b127de5b8383/cloudevents/bindings/nats-protocol-binding.md). Describe interoperability as a versioned template profile until cross-client fixtures pass.

The draft treats header names case-insensitively. [nats.go Header](https://github.com/nats-io/nats.go/blob/v1.56.0/nats.go#L4663-L4697) preserves spelling, performs case-sensitive lookup and Get returns only the first value. Emit the specified spelling. Inspect all names and values for repeated or ambiguous attributes, including `ce-id` plus `Ce-Id`. Reject conflicting content modes and unsupported required semantics. Pin printable wire values, percent encoding, quoted-string handling and exactly one decoding pass with fixtures covering spaces, quotes, percent signs, UTF-8 and invalid forms. Check trusted subject ownership separately from the claimed source.

## Preserve time and header evidence

Truncate the new producer's UTC instant to microseconds once, before persisting the envelope. Emit one spelling, for example `2026-12-20T12:30:45.123456Z`. Keep the original `ce-time` wire value in immutable attributes or `ce_time_raw`. An optional typed column can support queries. [PostgreSQL timestamps](https://www.postgresql.org/docs/18/datatype-datetime.html) have microsecond resolution. Reformatting a stored timestamp can turn a valid redelivery of an older nanosecond value into a false conflict or collapse two different values. Retain supported old spellings exactly on retry and redrive. Compare the original value even when parsed instants agree.

Do not flatten unvalidated headers to one string per key. Preserve each spelling and repeated value available to the client in a multivalue structure or a sequence of pairs. For undecodable deliveries record which bytes the transport actually exposed and where an operator can retrieve the original. A JSONB object with duplicated keys loses information. See [quarantine evidence](recovery.md#retain-the-originals).

## Stored publication

Use a typed job such as `publish_event_v1`. Its version describes the envelope independently of the payload schema.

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

Bind `destination` to the expected stream when the decision wins, for example `ORDERS`. Persist it alongside the subject. A product using logical destinations must retain the versioned mapping used for that obligation. A new default stream must never silently reroute a retained job. If the original target is unavailable or no longer permitted, hold the obligation for an authorized routing migration and record the resolution. Validate the original binding against allowed destinations before publish. This producer-side routing information is independent of the subscriber's business identity.

Encode once inside the winning decision. Preserve exact Protobuf bytes as base64 in JSONB. Retry by decoding that string. Rebuilding the payload from current domain state could publish later edits. [Protobuf serialization is not canonical](https://protobuf.dev/programming-guides/serialization-not-canonical/), even when two encodings convey the same values.

Compare subject, every immutable attribute and SHA-256 over original payload bytes on duplicate identity. Keep attempts, delivery details and trace context outside that equality. Restrict changes to job arguments and preserve independent control data with the producer's accepted decision. Check digest, routing and binding before every send. A digest stored beside a modifiable body cannot establish authenticity against someone able to rewrite both. Independently trusted evidence may be required for stronger audit policies.

## Out-of-order delivery

Two independent jobs can publish revision 2 before revision 1. UUID time, job IDs, timestamps, transaction start order and broker sequence cannot establish business commit order.

| Subscriber | Decision |
| --- | --- |
| Independent audit | Append each new fact once |
| Complete state snapshot | A newer revision can supersede prior ones only when intermediate effects are dispensable |
| Sequential state machine | Check legal transition and expected revision inside the effect transaction |
| Inventory | Check the exact reservation and its state |
| Strict publication order | Reopen the relay choice if the receiver cannot repair gaps |

For a contiguous history, accept `current + 1`. For `revision <= current` prove the prior outcome or safe obsolescence. A different fact claiming the same revision needs investigation. If `revision > current + 1`, save the original event, cause and expected predecessor durably before acknowledging. Hold affected successors while unrelated entities proceed.

A parked gap is pending work. Keep it separate from applied Inbox receipts. Fetch predecessors or trustworthy state from the owner, check the transition again, then create the final Inbox row, apply the effect and close the waiting record atomically. Reconstruct waiting work after restart. A missing history that cannot be repaired invalidates the independent delivery profile for that subscriber.

## Mixed releases

Track event wire schemas, River kind and argument formats, and storage migrations separately. Use Buf lint and FILE compatibility, reserve removed field numbers and names, and test old and new readers with actual retained bytes including unknown fields, missing values and changed defaults. Preserve older request equality rules as well.

1. Expand storage with additive migrations.
2. Install compatible subscribers and recovery readers.
3. Upgrade every eligible River maintenance leader, then job executors.
4. Demonstrate handling of old retained messages, delayed jobs and quarantine copies.
5. Enable writers of new formats. Incompatible event semantics need a new subject and type, for example `orders.drafted.v2`.
6. Retire a reader only after backlog, rollback, restore, redrive and public contract horizons close.

Dual publication under two new IDs can apply a single fact twice to a reader of both subjects. Agree a cutover boundary, separate subscriptions or a domain operation key before doing this. Avoid permanent dual writes. Roll back binaries only while they understand every stored state and outstanding obligation. Otherwise fence affected writers and repair forward.
