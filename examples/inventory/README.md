# Reserve limited stock in Inventory

Inventory owns fungible stock quantities (`available bigint >= 0`), individual holds and terminal closure decisions in PostgreSQL. Only this owner decrements or credits `available`. A reservation moves once from open (`reserved`) to either `confirmed` or `released`.

## How it works

1. **Schema and grants ([00001_inventory.sql](migrations/00001_inventory.sql), [verify.sql](verify.sql)).**
   * `app.stock_item` stores `(tenant_id, sku, available)` with `CHECK (available >= 0)` and grants `SELECT, UPDATE (available)` to `inventory_app`.
   * `app.stock_reservation` stores immutable holds keyed by `(tenant_id, reservation_id)` and `UNIQUE (tenant_id, principal_id, request_key)` with `SELECT, INSERT` only (no `UPDATE`, `DELETE` or `created_at` override).
   * `app.stock_reservation_decision` stores at most one terminal outcome (`confirmed` or `released`) per `(tenant_id, reservation_id)` and binds `(tenant_id, principal_id, outcome, request_key)` with `SELECT, INSERT` only (no `UPDATE`, `DELETE` or `decided_at` override). Because `inventory_app` has no `UPDATE` or `DELETE` privilege on reservations or decisions, PostgreSQL enforces terminal immutability without triggers.
2. **Atomic operations ([internal/stock](internal/stock/)).**
   * `Store.Reserve` / `stock.ReserveTx` runs under explicit `Read Committed` through [`postgres.Write`](../../internal/platform/postgres/transaction.go). It claims `(tenant_id, principal_id, request_key)` first with `INSERT ... ON CONFLICT DO NOTHING`, then decrements `available` conditionally (`WHERE available >= $3`). Replaying the winning key recovers the original reservation even when `available = 0` or write privileges are paused.
   * `Store.Confirm` / `stock.ConfirmTx` inserts `'confirmed'` once into `app.stock_reservation_decision` without changing `available`. A late or racing `Release` sees `'confirmed'` and returns `ErrAlreadyConfirmed`.
   * `Store.Release` / `stock.ReleaseTx` inserts `'released'` and credits `available = available + r.quantity` in one atomic CTE. Retrying `Release` after a lost reply or after a new reservation takes the freed unit targets the original `reservation_id`, leaves the new reservation untouched and returns `Replayed: true`.
   * `ValidReason` rejects `"timeout"` and `"expired"` as release reasons. For payment flows and Sagas, treat aging open holds (`created_at`) as a signal to reconcile payment state rather than to release stock automatically.
3. **Monolith, microservices and multi-SKU extension.**
   * In a monolith, call `store.Reserve` / `Confirm` / `Release` directly or compose `stock.ReserveTx` / `ConfirmTx` / `ReleaseTx` inside a shared `pgx.Tx` alongside River jobs or order writes (or attach `Store.AfterReserve` / `Store.AfterDecision`).
   * Across services, mount [`internal/handler`](internal/handler/reservations.go) behind [`internal/platform/identity/bearer`](../../internal/platform/identity/bearer/), wrap `stock.Store` in a delegated RPC server as in [Booking RPC](../booking/rpc/README.md), or call `ConfirmTx` / `ReleaseTx` inside an [Inbox](../../internal/platform/inbox/README.md) transaction with [Outbox](../../internal/platform/outbox/README.md).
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

Supply your own `stock.Authorizer`, caller authentication (`handler.Authenticate`), stock catalog seeding and server wiring (`web.NewProtectedWithMiddleware` or `peer.NewTLSServer`). Provision PostgreSQL with [deploy/postgres.sql](../../deploy/postgres.sql) (`-v owner=inventory -v roles=app`) and run `"$bin/migrate"` from `$app` under `inventory_migrator` (`search_path = app, pg_temp`), which applies migrations and runs `verify.sql`, before granting `CONNECT` to `inventory_app`.

## Verify in the template

```sh
go test -race -count=1 ./examples/inventory/...
go test -race -count=1 -tags=integration ./examples/inventory/integration
go test -race -count=1 -tags=integration -run '^TestInventoryAdoption$' ./tests/adoption
```

Keep [integration](integration/) and [tests/fixtures](../../tests/fixtures/) outside product code.
