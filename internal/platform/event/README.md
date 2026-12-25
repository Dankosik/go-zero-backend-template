# Binary event profile

[Catalog](../README.md) · [Event contracts](../../../docs/architecture/messaging/contracts.md) · [CloudEvents NATS draft](https://github.com/cloudevents/spec/blob/49337f2c280fc6305844d5bcab37b127de5b8383/cloudevents/bindings/nats-protocol-binding.md)

**Promise.** Binary CloudEvents NATS mapping for Protobuf payloads. Producer owns a `Binding` (exact subject, trusted source, versioned type, immutable schema URI); receiver binds expected values in code. Transport authenticates publishers and subject permissions separately. Copy [runtime/correlation](../runtime/correlation/correlation.go) and [runtime/strict](../runtime/strict/strict.go).

## API

* **Produce:** Validate/serialize Protobuf once, allocate lowercase UUIDv7, call `Binding.Encode(eventID, entityID, revision, occurredAt, bytes)` (`0` omits `ce-entityrevision`). Retains payload and may reuse unescaped strings; keep bytes/headers unchanged across retries except attempt trace context.
* **Consume:** Call `Binding.Parse` before body decoding (`Parse` alone checks only the shared envelope). Service verifies field presence, ranges, entity consistency, and permitted revisions.
* **Identity:** Compare full returned `Identity` on duplicate IDs (subject, attributes, original `ce-time` spelling, lowercase SHA-256 of bytes) + stable local subscription key; excludes trace context, broker sequence, and attempts.
* **Trace:** Encode trusted spans with `correlation.Traceparent` (readers accept W3C `traceparent` v`00` only). `StartAttempt` continues a valid parent on attempt 1 and links a fresh root on retry.

## Wire rules

* **Required:** `Nats-Msg-Id` == `ce-id`, `ce-specversion` (`1.0`), `ce-datacontenttype` (`application/protobuf`), `ce-source`, `ce-type`, `ce-subject`, `ce-dataschema`, `ce-time` (UTC 6 fractional digits + `Z` emitted; 9 digits accepted; preserve raw spelling).
* **Optional:** `ce-entityrevision` (positive decimal `int64`), `ce-causationid` (distinct UUIDv7 of cause), `traceparent` (v`00`).
* **Escaping:** Case-insensitive header names; repeated names/values fail. Uppercase percent-encode space, `"`, `%`, and non-ASCII UTF-8 in CloudEvents attributes; readers accept legacy double-quoted backslash escapes, then percent-decode once.

## Errors and quarantine

* `ErrInvalid`: invalid UTF-8, control chars, bad escaping, invalid IDs.
* `ErrUnsupported`: unknown CloudEvents attributes, unsupported types/versions/schemas, conflicting content modes.
* **Quarantine:** Retain raw subject/bytes. `MarshalHeader` writes JSON of base64 names → arrays of base64 values; `UnmarshalHeader` restores spelling, repeats, and non-UTF-8 bytes (maps lose cross-name transport order). `ExtractID` returns `""` on missing/ambiguous/mismatched IDs.

Test with `go test -count=1 ./internal/platform/event`; verify cross-client interoperability before relying on external publishers.
