# P0.4 Report the operations a service can serve

[Delivery roadmap](../../roadmap.md#p0-repair-the-first-development-loop) · [Lifecycle](../../operations/README.md#lifecycle) · [Database readiness](../../decisions/011-postgres.md)

**Goal.** A remote-only API loses readiness during a required peer outage. A service that can actually replay a saved decision locally keeps that path available. Installing a key parser and a receipt table establishes no such path by itself.

## Exercise a required peer

Run [the process suite](../../../tests/contract/foundation_test.go) with `just foundation`. Quotes requires Rates for paid requests. Exercise the missing peer at startup, during an outage and after recovery without replacing Quotes.

| Rates | Quotes liveness | Quotes readiness | Paid request | Local free request |
| --- | --- | --- | --- | --- |
| Available | 200 | 200 | 200 with the quoted fee | 200 |
| Unavailable | 200 | 503 | Bounded 503 | 200 |
| Recovered | 200 | 200 | Original result | 200 |

Standalone has no peer. Verify that it stays ready and still doubles the input. [Notes](../../../tests/data.md) checks required database access independently. Keep the smoke expectations with the operation when its dependency or drain policy changes.

## Preserve real local replay

Use the [Orders context](../../../tests/adoption/testdata/messaging/services/orders/internal/svc/servicecontext.go), [readiness checks](../../../tests/e2e/messaging_readiness_test.go) and [delivery rehearsal](../../../tests/e2e/messaging_test.go). Orders checks the actual replay projection under the serving login. Keep that service-owned decision.

**Accept.** Save a draft and stop Catalog. A matching authorized retry returns the saved 201 response without a new Catalog lookup, draft or obligation. A new intent fails within its existing budget. A different caller cannot retrieve the saved result. Remove a required replay read permission and observe readiness fail even when a database ping succeeds. Restore access and confirm recovery. A stopped Catalog alone must still allow startup with a usable replay store.

Exercise [the Messaging checks](../../../tests/messaging.md) against disposable stores. Contract regeneration leaves readiness and probe policy with the service owner.
