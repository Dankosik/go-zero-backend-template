# Save an order draft and notify another service

[Orders](orders/README.md) checks buyer, offer, and capacity, then commits draft, replay receipt, publication job, and expiry job in one [transaction](orders/internal/repository/draft.go). The HTTP response confirms that commit only, not downstream timing.

| Need | Start here | Verification |
| --- | --- | --- |
| Retry after lost reply | [Handler](orders/internal/handler/draft.go), [Catalog lookup](orders/internal/logic/draft.go) | [Concurrent winner, revoked access, Catalog outage](orders/integration/handler/draft_test.go) |
| Expire draft without broker | [Schedule](orders/internal/expiry/schedule.go), [worker](orders/internal/expiryworker/worker.go) ([draft expiry](orders/README.md#draft-expiry)) | [Early wake-up, restart, cancellation](orders/integration/expiryworker/recovery_test.go) |
| Publish after commit | [Relay](orders/internal/relayworker/command.go), [decision binding](orders/internal/obligation/check.go) | [Leader replacement](integration/worker_recovery_test.go), [exhausted attempts](orders/integration/repair/repair_test.go) |
| Apply event once per subscriber | [Audit](audit/README.md), [controlled redrive](audit/README.md#controlled-redrive) | [Delivery failures](audit/integration/consumer/delivery_test.go), [interruption](audit/integration/redrive/interrupt_test.go) |
| Wait for missing revision | [Projection](projection/README.md) | [Repair after restart](projection/integration/restart_test.go) |

## What to take into a product

- **Shared contract & DB ownership:** keep [order_drafted.proto](api/events/orders/events/v1/order_drafted.proto), [binding](internal/gen/events/orders/v1), and [typed validation](internal/drafted/drafted.go) with producer and subscribers. Orders uses [shared Catalog client](../rpc/gen/catalogv1). Each DB owner runs its own `cmd/migrate`, migrations, and `verify.sql` from its directory with migrator credentials; only Orders and Projection install River.
- **Product policy:** supply verified buyer identity and current permissions on every request (incl. retries), offer rules, expiry transitions, backlog limits, approval workflow, subscriber effects, and retention windows; pre-provision roles, stream, and durables, preserving DB history and original events across the outage window.
- **Test-only code:** leave `integration/` directories in the template (synthetic buyer, instrumented Catalog, interrupted workers, isolated DBs). [orders/integration/cmd/orders](orders/integration/cmd/orders/main.go) wires test routes; supply production authorization at [registration](orders/internal/handler/draft.go).

## Verify from the repository root

First command needs Go only; integration tests require Docker and `just tools` NATS binaries:

```sh
go test -count=1 ./examples/messaging/...
export PATH="$PWD/.tools/bin:$PATH"
go test -race -count=1 -tags=integration ./examples/messaging/... ./tests/resilience ./tests/compatibility/events ./tests/compatibility/jobs
```

Run `just generate` after contract edits ([buf.gen.yaml](buf.gen.yaml)). Check existing readers against [retained events](../../tests/compatibility/events/README.md) and [job arguments](../../tests/compatibility/jobs/README.md) before deploying a new writer.
