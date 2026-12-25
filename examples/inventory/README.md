# Reserve limited stock in Inventory

Inventory owns fungible stock (`available bigint >= 0`), holds, and terminal decisions in PostgreSQL. Only this owner debits/credits `available`; each hold transitions once from `reserved` to `confirmed` or `released`.

## How it works

### Schema and grants ([`00001_inventory.sql`](migrations/00001_inventory.sql), [`verify.sql`](verify.sql))

| Table | Keys & constraints | `inventory_app` grants | Guarantee |
| --- | --- | --- | --- |
| `app.stock_item` | `(tenant_id, sku, available)`, `CHECK (available >= 0)` | `SELECT, UPDATE (available)` | Non-negative stock; owner-only updates. |
| `app.stock_reservation` | `(tenant_id, reservation_id)`, `UNIQUE (tenant_id, principal_id, request_key)` | `SELECT, INSERT` (no `UPDATE`/`DELETE`/`created_at` override) | Immutable holds. |
| `app.stock_reservation_decision` | <=1 terminal outcome (`confirmed`/`released`) per `(tenant_id, reservation_id)`; binds `(tenant_id, principal_id, outcome, request_key)` | `SELECT, INSERT` (no `UPDATE`/`DELETE`/`decided_at` override) | Grants enforce immutability without triggers. |

### `Store.*` vs `*Tx` contract ([`internal/stock`](internal/stock/))

| API | Transaction, savepoint & grant rules |
| --- | --- |
| `Store.Reserve` ([`reserve.go`](internal/stock/reserve.go)) | Read-only pre-lookup recovers `OutcomeReplayed` even at `available = 0` or paused `INSERT`/`UPDATE`; else `postgres.Write` (`Read Committed`) + `Store.AfterReserve` only if `changed == true`. |
| `stock.ReserveTx` ([`reserve.go`](internal/stock/reserve.go)) | No pre-lookup; requires caller's `Read Committed` `pgx.Tx` (`Repeatable Read`/`Serializable` -> `idempotency.ErrUnresolved`) and `SELECT`+`INSERT` `stock_reservation`, `UPDATE (available)` `stock_item`. Runs `INSERT ... ON CONFLICT DO NOTHING` in a savepoint (`tx.Begin`) before `WHERE available >= $3`; rolls back only savepoint on `ErrUnavailable` (low stock / unknown SKU `23503`) or conflict so outer tx stays committable. Commit via `postgres.Commit`; run side effects (River/Outbox/order) only if `changed == true` (never replays); `postgres.Rollback` other errors. |
| `Store.Confirm` / `Release` ([`decision.go`](internal/stock/decision.go)) | Read-only `lookupDecision` first (works while writes paused), then `decideTx` in `postgres.Write` (`Read Committed`); `Store.AfterDecision` only if `changed == true`. |
| `stock.ConfirmTx` / `ReleaseTx` ([`decision.go`](internal/stock/decision.go)) | Caller's `Read Committed` `pgx.Tx`; needs `SELECT`+`INSERT` `stock_reservation_decision` (+ `UPDATE (available)` `stock_item` for `ReleaseTx`). `ON CONFLICT DO NOTHING` keeps outer tx usable; `changed == true` only on insert. `Confirm` keeps `available`; `Release` credits `available + r.quantity` in one atomic CTE. |

### `K1`, `K2`, and `Authorizer` matrix ([`handler`](internal/handler/reservations.go))

| Case | Outcome |
| --- | --- |
| Repeat `K1` matching `(reservation_id, order_id, reason, evidence_ref)` | `200 OK` (`Replayed: true`), no second stock change (even after hold `H2` takes freed stock). |
| Reuse `K1` with different hold/`orderId`/`reason`/`evidenceRef` | `422` (`idempotency.ErrMismatch`), or `403` **first** if `Authorizer` revoked access to saved hold. |
| Different key `K2` on closed hold (`Confirm`/`Release`, sequential or race) | `409` (`ErrAlreadyConfirmed`/`ErrAlreadyReleased`), zero state/stock change; `K2` stays unbound (reusable on `H2`). Inspect `H1` (`outcome`, `reason`, `evidenceRef`, `decidedAt`) via `GET /v1/reservations/{id}` (`Store.Get`). |
| `K2` on closed hold when `Authorizer` denies access (sequential or post-conflict) | `404` (conceals `ErrForbidden` **before** `409`). |
| Unknown payment, absence, timeout, or hold age (`created_at`) | Never authorizes `Release`; `ValidReason` rejects `"timeout"` and `"expired"`. |

### Option A contract, topologies, and multi-SKU

* **Option A:** one hold permits one logical payment per tenant. Settlement authorizes `Confirm` (`payment_settled`); definitive refusal, cancellation, reversal, or pre-payment cancellation authorizes `Release`. Retrying needs a new hold `H2`; late outcomes for `H1` target `(reservation_id, order_id)` and cannot close `H2`. Proof requires a trusted owner (`handler.Authenticate` + `stock.Authorizer`), never a client `reason` string alone.
* **Topologies:** in a monolith, call `store.*`, compose `*Tx`, or attach `After*`. Across services, mount [`internal/handler`](internal/handler/reservations.go) behind [`identity/bearer`](../../internal/platform/identity/bearer/), wrap `stock.Store` in delegated RPC ([Booking RPC](../booking/rpc/README.md)), or run [`events/`](events/subscriber/subscriber.go) (`00002_inbox.sql`, [`events/verify.sql`](events/verify.sql), [`inbox-reconcile`](events/cmd/inbox-reconcile/main.go), [`inbox-redrive`](events/cmd/inbox-redrive/main.go)) with [Payments `events/`](../payments/README.md#monolith-and-microservices-wiring): commits `app.inbox` + `ConfirmTx`/`ReleaseTx` (`Key = event_id`, `EvidenceRef = "payment:<payment_id>:<event_id>"`) before `DoubleAck` and quarantines conflicting/duplicate-key outcomes.
* **Multi-SKU:** base schema stores 1 SKU/hold (like [Orders](../messaging/orders/migrations/00001_drafts.sql)). For baskets, move `(sku, quantity)` into `stock_reservation_line` and lock `stock_item` with `ORDER BY sku FOR NO KEY UPDATE` on reserve and release ([`TestStock/multiple_items`](../../tests/integration/testdata/probe/stock_test.go)).

## Copy into a product

Follow the [copy workflow](../../docs/development/README.md#use-a-pattern-in-a-product) and [shared rules](../README.md#shared-rules-for-all-examples).

### Standalone Inventory

App + migrator only (for payment events, use [the Saga recipe](#inventory-and-payments-saga) in a fresh directory):

* **Copy & build:** `LICENSE`, `go.mod`, `go.sum`, `deploy/postgres.sql`; `examples/inventory/{verify.sql,cmd,internal,migrations}` -> `services/inventory/`; `internal/platform/{endpoint,idempotency,runtime,secretfile,postgres,web}`. Rename module (`example.org/inventory`), rewrite imports, tidy/verify/test, build `./services/inventory/cmd/migrate`, check `(cd services/inventory && "$bin/migrate" --plan)`.
* **Own & provision:** supply `stock.Authorizer`, `handler.Authenticate`, seeding, `web.NewProtected`. Provision via [`deploy/postgres.sql`](../../deploy/postgres.sql) (`-v owner=inventory -v roles=app`), run `migrate` as `inventory_migrator` (`DATA_ADDRESS`, `DATA_CA_FILE`, `DATA_PASSWORD_FILE`) from `services/inventory`, then grant `CONNECT` on `inventory` to `inventory_app`.

### Inventory and Payments Saga

Sole copy, provisioning, and JetStream spec for the two-service Saga ([`saga_adoption_test.go`](../../tests/adoption/saga_adoption_test.go); HTTP wiring is handwritten, no `goctl`):

* **Copy (`just tools` for Go + `buf`):** `LICENSE`, `go.mod`, `go.sum`, `deploy/postgres.sql`; `examples/{inventory,payments}` -> `services/` (excluding `*/integration`, `payments/events/gen`); `internal/platform/{endpoint,event,idempotency,inbox/{consume,runner,reconcile,redrive},jetstream,jobs,outbox/{record,relay},postgres,providerhttp,recovery,runtime,secretfile,telemetry,tlsroots,web}` (excluding `*_test.go`).
* **Codegen & build:** rename module (`example.org/acme`), rewrite `examples/(inventory|payments)` -> `services/$1` and prefix in `*.go`/`buf.gen.yaml`, run `(cd services/payments/events && buf generate api/events)` for [`payment_outcome.proto`](../payments/events/api/events/payments/events/v1/payment_outcome.proto), tidy/verify/test `./services/...`, build `./services/{inventory,payments}/events/cmd/migrate`, `./services/payments/cmd/api`, `./services/payments/events/cmd/{worker,relay,payment-recover}`, and `./services/inventory/events/cmd/{subscriber,inbox-reconcile,inbox-redrive}`.

Provision each DB separately with `deploy/postgres.sql`, run each migrator from its service root (applying `migrations/` + `events/migrations/` and both `verify.sql`), and grant `CONNECT` per DB only after verification:

| Provisioning args | Migrator & working dir | Runtime roles & tables |
| --- | --- | --- |
| `-v owner=inventory -v roles=app,worker` | [Inventory](events/cmd/migrate/main.go) (`inventory_migrator`, `services/inventory`) | `inventory_app` (API); `inventory_worker` (`app.inbox` + stock decisions, no River). |
| `-v owner=payments -v roles=app,worker` | [Payments](../payments/events/cmd/migrate/main.go) (`payments_migrator`, `services/payments`) | `payments_app` (enqueue); `payments_worker` (River + `app.outbox_publication`). |

* **JetStream:** limits stream `PAYMENTS` on `payments.outcome.v1`; durable pull consumer `INVENTORY_PAYMENT_OUTCOME` filtered to that subject (explicit acks, deliver-all, [consumer limits](../../internal/platform/jetstream/delivery.go); disposable configs in [`deploy/nats/testdata/`](../../deploy/nats/testdata/), test broker [`tests/fixtures/broker/server.go`](../../tests/fixtures/broker/server.go)). Separate mTLS identities + inbox prefixes for publish, consume, recovery; keep `inventory.payment_outcome` stable across restarts and bump generation when replacing stream history.
* **Consumer names & redrive:** subscriber and `inbox-reconcile -init` require nonempty trimmed `LogicalConsumer`, `Durable`, `Generation`; omit `-init`/`-start` to scan an existing subscription with exact stored values (quote historical YAML spaces). For `inbox-redrive`, copy exact untrimmed `logical_consumer` into `Approval.Consumer` — trimming alters Inbox key and stock-decision principal ([`saga_test.go`](integration/saga_test.go)).
* **Runtime:** pass `-f` to [Payments event commands](../payments/README.md#monolith-and-microservices-wiring) and [`subscriber.yaml`](events/cmd/subscriber/subscriber.yaml). Product owns auth, seeding, provider creds, and payment initiation.

## Verify in the template

```sh
just tools
export PATH="$PWD/.tools/bin:$PATH" GOENV=off GOFLAGS='' GOWORK=off GOTOOLCHAIN=local
go test -race -count=1 ./examples/inventory/...
python3 -IB dev/check_no_skip.py -- go test -race -count=1 -tags=integration ./examples/inventory/integration
python3 -IB dev/check_no_skip.py -- go test -race -count=1 -tags=integration -run '^(TestInventoryAdoption|TestInventoryPaymentsSagaAdoption)$' ./tests/adoption
```

| Suite | File | Coverage |
| --- | --- | --- |
| Core & HTTP | [reservation_test.go](integration/reservation_test.go) | Migrations/grants, last-unit contention, confirm/release, HTTP flow. |
| Hardening & faults | [hardening_test.go](integration/hardening_test.go), [faults_test.go](integration/faults_test.go), [ownership_test.go](integration/ownership_test.go) | Savepoints on `ErrUnavailable`, concurrent `K1`/`K2`, double release, `403`-before-`422`, `404`-before-`409`, `ErrCommitUnknown`, pool ownership. |
| Saga | [saga_test.go](integration/saga_test.go), [saga_signals_test.go](integration/saga_signals_test.go) | Cross-DB Outbox/Inbox, JetStream redelivery, original-consumer redrive, diagnostic signals. |
| Adoption | [inventory_adoption_test.go](../../tests/adoption/inventory_adoption_test.go), [saga_adoption_test.go](../../tests/adoption/saga_adoption_test.go) | `TestInventoryAdoption` and `TestInventoryPaymentsSagaAdoption` copied module builds/grants. |
