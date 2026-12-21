# Save an order draft and notify another service

[Orders](orders/README.md) accepts a draft after checking the buyer, offer and available capacity. The [transaction](orders/internal/repository/draft.go) saves the draft, replay receipt, publication and expiry job together. The HTTP response confirms that commit. It says nothing about when another service will react.

| Need | Start here | Check the result |
| --- | --- | --- |
| Repeat a request after losing the reply | [Handler](orders/internal/handler/draft.go) and [Catalog lookup](orders/internal/logic/draft.go) | [Concurrent winner, revoked access and Catalog outage](orders/integration/handler/draft_test.go) |
| Expire a draft without a broker | [Schedule](orders/internal/expiry/schedule.go) and [worker](orders/internal/expiryworker/worker.go) | [Early wake-up, restart and cancellation](orders/integration/expiryworker/recovery_test.go) |
| Publish after commit | [Relay](orders/internal/relayworker/command.go) and [decision binding](orders/internal/obligation/check.go) | [Maintenance leader replacement](integration/worker_recovery_test.go) and [exhausted attempts](orders/integration/repair/repair_test.go) |
| Apply an event once per subscriber | [Audit](audit/README.md) and [controlled redrive](audit/cmd/audit-redrive/README.md) | [Delivery failures](audit/integration/consumer/delivery_test.go) and [interruption](audit/integration/redrive/interrupt_test.go) |
| Wait for a missing revision | [Projection](projection/README.md) | [Repair after restart](projection/integration/restart_test.go) |

## What to take into a product

Select the service code and its platform dependencies. Keep the [event schema](api/events/orders/events/v1/order_drafted.proto), [binding](internal/gen/events/orders/v1) and [typed validation](internal/drafted/drafted.go) with the producer and its subscribers. Orders uses the [shared Catalog client](../rpc/gen/catalogv1). Each database owner has its own `cmd/migrate`, migrations and `verify.sql`. Run the migration command from that owner's directory with its migrator credentials. Only Orders and Projection install River.

Supply a verified buyer and current product permissions for every request, including retries. Choose the offer rules, expiry transition, backlog limits, approval process, subscriber effects and retention window. Provision the database roles, stream and durables before starting the workers. Recovery depends on preserving the database history and the original events for the supported outage window.

Leave all `integration/` directories in the template. They supply a synthetic buyer, an instrumented Catalog, interrupted worker processes and isolated databases. The [Orders HTTP command](orders/integration/cmd/orders/main.go) demonstrates route wiring for those tests. A product supplies its own authorization at [registration](orders/internal/handler/draft.go).

## Verify from the repository root

Run the first command with Go alone. The process tests also require local Docker and the NATS tools installed by `just tools`.

```sh
go test -count=1 ./examples/messaging/...
export PATH="$PWD/.tools/bin:$PATH"
go test -race -count=1 -tags=integration ./examples/messaging/... ./tests/resilience ./tests/compatibility/events ./tests/compatibility/jobs
```

Run `just generate` after changing the event contract. The [local Buf template](buf.gen.yaml) maps the schema to its owning package. Check existing readers against [retained events](../../tests/compatibility/events/README.md) and [job arguments](../../tests/compatibility/jobs/README.md) before deploying a new writer.
