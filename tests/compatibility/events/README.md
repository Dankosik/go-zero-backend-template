# Retained event examples

[`drafted.json`](drafted.json) is an immutable synthetic first-release history for the [Orders fixture](../../../examples/messaging/internal/drafted), built independently of the current writer. Keep base64 binary Protobuf `Data` and multivalue `Header` untouched; add a new file per contract extension.

Targets `ORDERS` / `orders.drafted.v1`: 2 units of `c3ea8174-bda8-4d58-a270-8c8fe353628a`, explicit `0` USD cents, Catalog rev `7`, Orders rev `1`. [Identity tests](drafted_test.go) pin IDs, time spellings, subject, schema, source, type and digest; [typed tests](../../../examples/messaging/integration/drafted/drafted_test.go) verify values and presence.

| Record | Reader outcome |
| --- | --- |
| `current` | Writer emits specified UTC microseconds and payload bytes. |
| `legacy` | Reads 9 fractional digits + leading unknown field `7=4`; hashes original bytes pre-reserialization. |
| `duplicate` | Delivery >1 day later with different `traceparent`/`Fixture-Received-At` keeps same identity. |
| `conflict` | Different occurrence spelling for same instant yields distinct identity. |
| `ambiguous` | Rejects repeated type and mixed-case IDs while retaining all values. |

[`drafted_unsupported.json`](drafted_unsupported.json) sets event type v2 on the current payload: generic envelope reader accepts; Orders reader returns `event.ErrUnsupported`. Register every new `drafted*.json` in both `TestRetainedIdentities` and `TestRetainedOrders`.

```sh
go test -count=1 ./internal/platform/event ./tests/compatibility/events ./examples/messaging/integration/drafted
```

Local readers/writer only (no external services); broker redelivery, SQL persistence and predecessor rollback require separate evidence.
