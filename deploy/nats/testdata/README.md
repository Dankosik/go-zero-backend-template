# Disposable JetStream profile

The [broker fixture](../../../tests/fixtures/broker/server.go) starts an isolated loopback server per test with fresh CA (in-memory signing key), keys, file store, random port, and provisioning context. Orderly restarts reuse port and store; missing or mismatched tools fail fast.

Run [transport checks](../../../tests/integration/jetstream/jetstream_test.go) from repo root with **Go 1.27.5**:

```sh
just tools
PATH="$PWD/.tools/bin:$PATH" go test -count=1 -race -tags=integration ./internal/platform/jetstream ./tests/integration/jetstream
```

## Local budgets

* **Stream:** `1h`, `256` msgs, `16 MiB`, `64 KiB`/msg (first hit wins); `1` file-backed replica, `always` sync, `2s` dup window.
* **Audit pull/durable:** `1` msg, `128 KiB`, `5s`/request; `2` active handlers across replicas; `3s` wait, `3` deliveries.
* **Advisories:** `JS_ADVISORIES` captures max-delivery advisories for primary audit (and both `StartInvitations` durables); retained-history scans still own lost notifications.

## Principals and topologies

Client cert subjects map to users; each receives reply prefix `_INBOX.<user>`.

| Profile | Principal | Scope |
| --- | --- | --- |
| Base (`ORDERS`) | `orders_pub` | Publish `orders.drafted.v1` (`+ orders.amended.v1` in `StartProjection`) |
| Base (`ORDERS`) | `audit_sub` | Info/pull/ACK on `AUDIT_ORDER_DRAFTED` |
| Base (`ORDERS`) | `second_sub` | Info/pull/ACK on `SECOND_ORDER_DRAFTED` |
| Base (`ORDERS`) | `audit_recovery` | Lookup/info on `ORDERS` (all subjects) & `JS_ADVISORIES`; primary audit info |
| Base (`ORDERS`) | `js_provisioner` | Server stream mgmt; `ORDERS` consumer mgmt |
| `StartInvitations` | `audit_sub`, `mail_sub` | `INVITATIONS` (`invitations.created.v1`), `AUDIT_INVITATION_CREATED`, `MAIL_INVITATION_CREATED` ([mail.json](mail.json)), `JS_ADVISORIES`; subscribers access only own durable & inbox |
| `StartProjection` | `projection_sub`, `projection_pub`, `projection_recovery` | `PROJECTION_ORDERS`, publish `projection.applied.v1`, whole-stream `PROJECTIONS` recovery |
| `StartProjection` | `audit_observer` | [Subscriber commit check](../../../tests/resilience/subscriber_test.go): read primary Audit ACKs & own inbox; no publish |

Limits force repeatable local failures—size production from measured throughput, backlog, processing time, storage, and recovery targets. Cleanup deletes history; keep retained history and owner ledgers for real rollbacks.
