# Disposable JetStream profile

The [broker fixture](../../../tests/fixtures/broker/server.go) starts a separate loopback process and creates a new certificate authority, keys, file store, random port and provisioning context for each test. The authority signing key stays in memory. An orderly restart uses the original port and store. The fixture checks tool versions and fails on missing dependencies.

Run the [transport checks](../../../tests/integration/jetstream/jetstream_test.go) from the template root with Go 1.27.5.

```sh
just tools
PATH="$PWD/.tools/bin:$PATH" go test -count=1 -race -tags=integration ./internal/platform/jetstream ./tests/integration/jetstream
```

The local history budget is one hour, 256 messages, 16 MiB and 64 KiB per message, whichever limit applies first. The server uses one file-backed replica, always sync and a two-second duplicate window. The audit pull limit is one message, 128 KiB and five seconds per request. Two handlers can be active across replicas. The durable waits three seconds and permits three deliveries. The advisory stream captures maximum delivery notifications for the primary audit consumer. An independent retained-history scan still owns lost notifications.

The server maps client certificate subjects to users. Each user has a separate reply prefix under `_INBOX.<user>`.

| User | Publish permissions |
| --- | --- |
| `orders_pub` | `orders.drafted.v1` |
| `audit_sub` | Info, pull and ACK for `AUDIT_ORDER_DRAFTED` |
| `second_sub` | Info, pull and ACK for `SECOND_ORDER_DRAFTED` |
| `audit_recovery` | Ordinary lookup and info for `ORDERS` and `JS_ADVISORIES`, primary audit consumer info |
| `js_provisioner` | Stream management for this isolated server and consumer management for `ORDERS` |

`StartInvitations` provisions `INVITATIONS` (`invitations.created.v1`), `AUDIT_INVITATION_CREATED` (for `audit_sub`), `MAIL_INVITATION_CREATED` (for `mail_sub`, using [mail.json](mail.json)), and `JS_ADVISORIES` capturing max-delivery advisories for both durables. Each subscriber identity can only access its own durable consumer and reply inbox.

`StartProjection` adds `orders.amended.v1` to `ORDERS` and its producer's permissions. It issues separate credentials to `projection_sub` on `PROJECTION_ORDERS`, `projection_pub` on `projection.applied.v1` and `projection_recovery` for `PROJECTIONS`. Recovery authorizations cover a whole stream, including its extra subject.

The [subscriber commit check](../../../tests/resilience/subscriber_test.go) uses a separate `audit_observer` certificate issued by `StartProjection`. This observer can read the primary Audit consumer's acknowledgement signals and its own reply inbox. It cannot publish.

These settings exercise repeatable local failures. Derive deployment limits from measured throughput, backlog, processing time, storage and recovery objectives. Disposable fixture cleanup removes its history. Preserve retained history and owner ledgers for any real rollback.
