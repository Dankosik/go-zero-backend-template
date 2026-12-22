# Reserve limited stock in Inventory

Inventory owns fungible stock quantities (`available bigint >= 0`), individual holds and terminal closure decisions in PostgreSQL. Only this owner decrements or credits `available`. A reservation moves once from open (`reserved`) to either `confirmed` or `released`.

## How it works

1. **Schema and grants ([00001_inventory.sql](migrations/00001_inventory.sql), [verify.sql](verify.sql)).**
   * `app.stock_item` stores `(tenant_id, sku, available)` with `CHECK (available >= 0)` and grants `SELECT, UPDATE (available)` to `inventory_app`.
   * `app.stock_reservation` stores immutable holds keyed by `(tenant_id, reservation_id)` and `UNIQUE (tenant_id, principal_id, request_key)` with `SELECT, INSERT` only (no `UPDATE`, `DELETE` or `created_at` override).
   * `app.stock_reservation_decision` stores at most one terminal outcome (`confirmed` or `released`) per `(tenant_id, reservation_id)` and binds `(tenant_id, principal_id, outcome, request_key)` with `SELECT, INSERT` only (no `UPDATE`, `DELETE` or `decided_at` override). Because `inventory_app` has no `UPDATE` or `DELETE` privilege on reservations or decisions, PostgreSQL enforces terminal immutability without triggers.
2. **Atomic operations and transaction composition ([internal/stock](internal/stock/)).**
   * **`Store.Reserve` vs `stock.ReserveTx` ([reserve.go](internal/stock/reserve.go)).** `Store.Reserve` checks the winning `(tenant_id, principal_id, request_key)` with a read-only lookup first, so replaying the winning key recovers the original reservation (`OutcomeReplayed`) even when `available = 0` or `INSERT` / `UPDATE` privileges are temporarily paused; otherwise it opens an explicit `Read Committed` transaction via [`postgres.Write`](../../internal/platform/postgres/transaction.go) and runs `Store.AfterReserve` only when `changed == true`. Direct `stock.ReserveTx` skips the read-only pre-lookup and runs inside the caller's `pgx.Tx`, starting with `INSERT ... ON CONFLICT DO NOTHING` inside a savepoint (`tx.Begin`) before decrementing `available` (`WHERE available >= $3`). Direct `ReserveTx` therefore requires `SELECT` + `INSERT` on `app.stock_reservation` and `UPDATE (available)` on `app.stock_item`, requires the caller's transaction to use `Read Committed` (under `Repeatable Read` or `Serializable`, a post-conflict `SELECT` cannot see a newly committed winner and fails closed with `idempotency.ErrUnresolved`), rolls back only its internal savepoint on `ErrUnavailable` (insufficient stock or unknown SKU `23503`) or key conflict so the caller's outer transaction remains committable, and returns `changed == true` only for a newly created hold — commit the outer transaction with `postgres.Commit` and run transactional side effects (River job, Outbox row, order update) only when `changed == true`, never on `changed == false` replays; roll back the outer transaction on other errors via `postgres.Rollback`.
   * **Confirm, release and decision keys ([decision.go](internal/stock/decision.go), [handler](internal/handler/reservations.go)).** `Store.Confirm` / `Store.Release` run a read-only `lookupDecision` first (recovering the winning key even while writes are paused), then run `decideTx` in `postgres.Write` (`Read Committed`), invoking `Store.AfterDecision` only when `changed == true`. Direct `stock.ConfirmTx` / `stock.ReleaseTx` compose inside a caller's `Read Committed` `pgx.Tx`, require `SELECT` + `INSERT` on `app.stock_reservation_decision` (plus `UPDATE (available)` on `app.stock_item` for `ReleaseTx`), leave the outer transaction usable on domain rejections via `ON CONFLICT DO NOTHING`, and return `changed == true` only when this call inserts the terminal decision. `Confirm` inserts `'confirmed'` without changing `available`; `Release` inserts `'released'` and credits `available = available + r.quantity` in one atomic CTE.
   * **Original key (`K1`) vs second key (`K2`).** Each closed reservation binds durably to the single winning command key `(tenant_id, principal_id, outcome, request_key)`. Repeating `POST /v1/reservations/{id}/confirm` or `/release` with the original key `K1` and identical `(reservation_id, order_id, reason, evidence_ref)` recovers the saved decision (`200 OK`, `Replayed: true`) with no second stock change, including after a new reservation `H2` takes the freed stock. Reusing `K1` with a different reservation, `orderId`, `reason` or `evidenceRef` returns `422 Unprocessable Entity` (`idempotency.ErrMismatch`), or `403 Forbidden` first if `Authorizer` revoked access to the saved reservation. A command with a different key `K2` targeting an already-closed reservation returns `409 Conflict` (`ErrAlreadyConfirmed` or `ErrAlreadyReleased`) identically both sequentially and after a concurrent race, for both `Confirm` and `Release`, with no state change and no stock credit (if `Authorizer` denies access to the reloaded closed reservation, both sequential and post-conflict paths conceal object-level `ErrForbidden` as `404 Not Found` before disclosing conflict). Because `K2` is rejected and not bound to `H1`, it carries no replay promise for `H1` and remains unbound for a fresh command on another open reservation `H2`; callers inspect `H1`'s recorded outcome, `reason`, `evidenceRef` and `decidedAt` via `GET /v1/reservations/{id}` (`Store.Get`).
   * **Agreed payment contract (Option A).** Within a tenant, one reservation permits one logical payment. Payment settlement authorizes `Confirm` (`payment_settled`); a definitive refusal, cancellation, reversal or pre-payment cancellation of that payment authorizes `Release`. A new payment attempt after refusal requires a new reservation (`H2`); a late outcome for `H1` targets `H1` by `(reservation_id, order_id)` and cannot close `H2`. Unknown payment outcome, temporary absence during reconciliation, timeout or local hold age (`created_at`) alone never authorize `Release`: `ValidReason` rejects `"timeout"` and `"expired"`, and proof of payment outcome must come from a trusted workflow owner (`handler.Authenticate` + `stock.Authorizer`) — a client-supplied `reason` string alone proves nothing.
3. **Monolith, microservices and multi-SKU extension.**
   * In a monolith, call `store.Reserve` / `Confirm` / `Release` directly or compose `stock.ReserveTx` / `ConfirmTx` / `ReleaseTx` inside a shared `pgx.Tx` alongside River jobs or order writes (or attach `Store.AfterReserve` / `Store.AfterDecision`).
   * Across services, mount [`internal/handler`](internal/handler/reservations.go) behind [`internal/platform/identity/bearer`](../../internal/platform/identity/bearer/), wrap `stock.Store` in a delegated RPC server as in [Booking RPC](../booking/rpc/README.md), or adopt the [`events/`](events/subscriber/subscriber.go) Inbox consumer (`payments.outcome.v1` on stream `PAYMENTS`) together with [Payments `events/`](../payments/README.md#monolith-and-microservices-wiring). The `events/` extension provisions `inventory_worker` without River (`roles=app,worker`, [00002_inbox.sql](events/migrations/00002_inbox.sql), [events/verify.sql](events/verify.sql)), binds durable `INVENTORY_PAYMENT_OUTCOME`, commits `app.inbox` + `stock.ConfirmTx` / `stock.ReleaseTx` (`Key = event_id`, `EvidenceRef = "payment:<payment_id>:<event_id>"`) before `DoubleAck`, quarantines conflicting/duplicate-key outcomes, and ships [inbox-reconcile](events/cmd/inbox-reconcile/main.go) and [inbox-redrive](events/cmd/inbox-redrive/main.go).
   * The base schema holds one SKU per reservation (matching [Orders](../messaging/orders/migrations/00001_drafts.sql)). Products that need multi-SKU baskets can move `(sku, quantity)` into a child `stock_reservation_line` table and lock `stock_item` rows with `ORDER BY sku FOR NO KEY UPDATE` on both reserve and release, following the lock-order check in [`TestStock/multiple_items`](../../tests/integration/testdata/probe/stock_test.go).

## Copy into a product

Start at the repository root with Go from `go.mod` on `PATH`.

```sh
set -e
export GOENV=off GOWORK=off GOTOOLCHAIN=local
product=$(mktemp -d)
platform=internal/platform
app=services/inventory
src=examples/inventory
mkdir -p "$product/$app" "$product/$platform" "$product/deploy"
cp LICENSE go.mod go.sum "$product/"
cp deploy/postgres.sql "$product/deploy/"
cp "$src/verify.sql" "$product/$app/"
for part in cmd internal migrations; do
  cp -R "$src/$part" "$product/$app/"
done
for package in endpoint idempotency runtime postgres web; do
  cp -R "$platform/$package" "$product/$platform/"
done
cd "$product"
go mod edit -module=example.org/inventory
find services internal -name '*.go' -exec perl -pi -e \
  's!example\.com/backend/examples/inventory!example.org/inventory/services/inventory!g; s!example\.com/backend/!example.org/inventory/!g' {} +
go mod tidy
go mod verify
go test -mod=readonly -race -count=1 ./...
bin=$(mktemp -d)
go build -mod=readonly -o "$bin/migrate" "./$app/cmd/migrate"
(cd "$app" && "$bin/migrate" --plan)
```

Supply your own `stock.Authorizer`, caller authentication (`handler.Authenticate`), stock catalog seeding and server wiring (`web.NewProtectedWithMiddleware` or `peer.NewTLSServer`). Provision PostgreSQL with [deploy/postgres.sql](../../deploy/postgres.sql) (`-v owner=inventory -v roles=app`, or `-v roles=app,worker` when adopting `events/`) and run `"$bin/migrate"` from `$app` under `inventory_migrator` (`search_path = app, pg_temp`), which applies migrations and runs `verify.sql`, before granting `CONNECT` to `inventory_app` (and `inventory_worker` for `events/`).

## Verify in the template

```sh
just tools
export PATH="$PWD/.tools/bin:$PATH" GOENV=off GOFLAGS='' GOWORK=off GOTOOLCHAIN=local
go test -race -count=1 ./examples/inventory/...
python3 -IB dev/check_no_skip.py -- go test -race -count=1 -tags=integration ./examples/inventory/integration
python3 -IB dev/check_no_skip.py -- go test -race -count=1 -tags=integration -run '^(TestInventoryAdoption|TestInventoryPaymentsSagaAdoption)$' ./tests/adoption
```

Keep [integration](integration/) and [tests/fixtures](../../tests/fixtures/) outside product code.
