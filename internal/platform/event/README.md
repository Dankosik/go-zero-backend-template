# Binary event profile

The producer owns a `Binding` with the exact broker subject, trusted source, versioned type and immutable schema URI. Bind a receiver to the expected values in code. The transport must authenticate publishers and enforce subject permissions separately.

1. Validate the typed payload and serialize it once. Allocate a canonical lowercase UUIDv7 for this occurrence. Call `Binding.Encode` with the event ID, entity ID, revision, occurrence time and original Protobuf bytes. A zero revision omits the optional attribute. The message retains the payload and may reuse unescaped strings. Keep the returned bytes and headers unchanged for retries, apart from attempt context.
2. At the receiver, call `Binding.Parse` before decoding the body. The package function `Parse` alone checks the shared envelope without matching a producer. Let the service verify typed field presence, ranges, entity consistency and permitted revisions before applying an effect.
3. Compare the entire returned `Identity` on repeated IDs. It includes the subject, attributes, original `ce-time` spelling and lowercase SHA-256 of the received bytes. The local receipt also needs a stable subscription key. Trace context, broker sequence and delivery attempts stay outside identity.

## Wire rules

This template uses a binary profile of the [CloudEvents NATS working draft](https://github.com/cloudevents/spec/blob/49337f2c280fc6305844d5bcab37b127de5b8383/cloudevents/bindings/nats-protocol-binding.md). The body contains Protobuf. The required headers are `Nats-Msg-Id`, `ce-id`, `ce-specversion` (`1.0`), `ce-source`, `ce-type`, `ce-subject`, `ce-time`, `ce-dataschema` and `ce-datacontenttype` (`application/protobuf`). Both IDs must match. Emit UTC with six fractional digits and a final `Z`. The reader also accepts nine digits. Store the original time string even if a parsed timestamp is available.

Use a positive decimal int64 for `ce-entityrevision`. A derived event can add `ce-causationid` with the distinct UUIDv7 of its cause. Copy [runtime/correlation](../runtime/correlation/correlation.go) and [runtime/strict](../runtime/strict/strict.go) with this package. Use `correlation.Traceparent` to encode a trusted span context. Readers accept only version 00 W3C `traceparent`. `StartAttempt` continues a valid parent for the initial attempt and links a fresh root on retry.

Header names are case-insensitive. Repeated names or values fail validation. Encode spaces, double quotes, percent signs and non-ASCII UTF-8 bytes as uppercase percent escapes in CloudEvents attributes. Readers accept legacy double-quoted values with backslash escapes, then decode percent escapes once. Invalid UTF-8, control characters, malformed escaping and invalid IDs return `ErrInvalid`. Unknown CloudEvents attributes, unsupported types, versions, schemas and conflicting content modes return `ErrUnsupported`.

For quarantine, retain the original subject and bytes. `MarshalHeader` stores a JSON object with base64 names and arrays of base64 values. `UnmarshalHeader` reconstructs each spelling, repeated value and non-UTF-8 byte exposed by the client. A map cannot recover the transport's original order across different names. `ExtractID` returns an empty string when the two IDs are missing, ambiguous or inconsistent.

Run `go test -count=1 ./internal/platform/event` for the local wire, evidence and trace checks. Verify cross-client interoperability before relying on an external publisher.
