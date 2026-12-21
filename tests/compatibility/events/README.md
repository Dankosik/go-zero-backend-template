# Retained event examples

[drafted.json](drafted.json) is a synthetic first-release history for the [Orders fixture](../../adoption/testdata/messaging/internal/drafted). It was assembled independently of the current writer. Keep the original binary Protobuf in each base64 `Data` field and the multivalue `Header` structure intact. Add a new example when extending the contract.

The fixture targets `ORDERS` on `orders.drafted.v1`. Each message describes a draft with two units of product `c3ea8174-bda8-4d58-a270-8c8fe353628a`, an explicitly present price of zero USD cents, Catalog offer revision 7 and Orders revision 1. The [identity assertions](drafted_test.go) pin the IDs, time spellings, subject, schema, source, type and digest. The [typed assertions](../../adoption/testdata/messaging/internal/drafted/drafted_test.go) check the retained field values and presence.

| Record | Reader outcome |
| --- | --- |
| `current` | New writer emits the specified UTC microseconds and payload bytes. |
| `legacy` | Read nine fractional digits. The leading unknown field 7 has value 4. Hash the original bytes before any reserialization. |
| `duplicate` | A synthetic delivery more than a day later has different `traceparent` and `Fixture-Received-At` values and the same identity. |
| `conflict` | Only the occurrence spelling changes. The two strings represent the same instant and produce distinct identities. |
| `ambiguous` | Reject the repeated type and mixed-case IDs. Preserve all values for investigation. |

[drafted_unsupported.json](drafted_unsupported.json) keeps the current payload and changes the event type to v2. The generic envelope reader accepts the layout. The Orders reader must return `event.ErrUnsupported`. Add every new `drafted*.json` and its expected records to both `TestRetainedIdentities` and `TestRetainedOrders`.

Run from the template root with no external services.

```sh
go test -count=1 ./internal/platform/event ./tests/compatibility/events ./tests/adoption/testdata/messaging/internal/drafted
```

These checks cover the local readers and writer. Broker redelivery, SQL persistence and rollback against an actual predecessor require separate evidence.
