# Event contracts

[Contract map](../README.md) · [Delivery semantics](../../docs/decisions/005-delivery-profile.md)

A producer owns event meaning. A consumer owns its logical subscription and local effect. Use an immutable event ID, producer, type and version, entity ID, occurrence time and typed payload. Include a revision when order matters. Carry correlation and approved trace context separately. Keep raw HTTP keys and credentials out of messages.

Put each Protobuf source in `api/events/NAME/events/vN/event_name.proto`, with package `NAME.events.vN`. Use the primary service name of the producer and a version starting at `v1`. Omit `go_package`. Add a file mapping in [buf.events.yaml](../../buf.events.yaml) for each schema. Run `just schema` and `just generate events`, then commit the source, mapping and `internal/gen/events/NAME/vN` bindings together. The [OrderDrafted example](../../tests/adoption/testdata/messaging/api/events/orders/events/v1/order_drafted.proto) and its bindings live under `tests/adoption/testdata/messaging`.

Use [typed binary Protobuf](../../docs/decisions/004-contracts.md) under `api/events` with Buf lint, FILE compatibility and retained wire fixtures. Encode once and store the bytes as base64 in River job JSON. Preserve bytes, subject and event attributes during retry and redrive. A new business decision gets a new ID.

**NATS mapping.** Use [CloudEvents 1.0.2 attributes](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md). Its [released NATS binding](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/nats-protocol-binding.md) specifies structured mode only. This template selects binary mode following the [1.0.3 working draft](https://github.com/cloudevents/spec/blob/49337f2c280fc6305844d5bcab37b127de5b8383/cloudevents/bindings/nats-protocol-binding.md). Pin fixtures and verify cross-client header spelling, escaping and decoding before external interoperability claims.

| Field | Contract |
| --- | --- |
| `ce-specversion`, `ce-id` | `1.0` and a globally unique `uuid.NewV7()` generated once. `Nats-Msg-Id` must equal `ce-id`. UUID time conveys no commit order. |
| `ce-source`, `ce-type`, `ce-subject` | Trusted producer URI reference, versioned event type and entity ID. Check against the authorized NATS subject. |
| `ce-time`, `ce-dataschema`, `ce-datacontenttype` | RFC 3339 UTC with six fractional digits and `Z`, immutable schema URI and `application/protobuf`. Accept retained nine-digit values and compare original time strings. |
| `ce-entityrevision` | Optional monotonic revision. Persist gaps before ACK and obtain missing state from the owner. |
| `ce-causationid` | Optional canonical UUIDv7 identifying the distinct event that caused this fact. |
| `traceparent` | Separate, validated W3C attempt context. Exclude from identity checks. |

The [binary profile](../../internal/platform/event/README.md) defines escaping, attempt context and evidence storage. Reject duplicate or ambiguous headers. Store the original subject, immutable attributes and SHA-256 of payload bytes. Quarantine inconsistent reuse and unsupported versions before acknowledging. Check the [retained examples](../../tests/compatibility/events/README.md) before extending a reader.

| Proposed subject | Producer | Intended consumer and effect |
| --- | --- | --- |
| `orders.drafted.v1` | Orders | Audit fixture records the snapshot. No fulfillment starts. |
| `orders.created.v1` | Orders | Inventory attempts a reservation after explicit placement. |
| `inventory.reserved.v1` | Inventory | Payments creates a payment intent. |
| `inventory.rejected.v1` | Inventory | Orders records unavailable stock. |
| `payments.succeeded.v1` | Payments | Orders confirms the matching order. |
| `payments.failed.v1` | Payments | Orders starts compensation after a definitive failure. |
| `orders.release-requested.v1` | Orders | Inventory releases the matching reservation. This is a [directed request](../../docs/patterns/research/saga-choreography.md#where-the-shop-directs-recovery). |
| `inventory.released.v1` | Inventory | Orders completes cancellation. |
| `orders.confirmed.v1` | Orders | Notifications schedules delivery. |

Prefer additive changes. Preserve decoding of outstanding event and job versions. Test duplicates, missing predecessors, malformed payloads, stale revisions and replay during a rolling upgrade. A timestamp or stream position alone cannot prove business causality.
