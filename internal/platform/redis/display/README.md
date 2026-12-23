# Display cache-aside

[Valkey and Redis client](../README.md) · [Cache policy](../../../../docs/patterns/cache-aside.md) · [Worked caller](../../../../examples/notes/internal/notes/display.go)

Use `display.Cache[T]` for a small, explicitly delay-tolerant public representation backed by a primary PostgreSQL read. Never use a display cache to decide permissions, checkout prices, inventory availability, idempotent replay or payment reconciliation.

## What this package owns

* **Bounded freshness.** Samples `time.Now()` before calling `load(ctx)`, computes `limit = MaxAge - 2*ClockError - 1ms` and rejects zero, future or expired timestamps at lookup and again after reauthorization. Sets a bounded Valkey expiration (`PX`/`EX`) to remaining lifetime minus `0..10%` jitter and skips `SET` whenever the remaining lifetime is non-positive so a zero TTL can never persist a key indefinitely.
* **Safe degradation.** Accepts a `nil` `*goredis.Client` (with `TrustedClock: false`) and `TrustedClock: false` with a live client: both emit `cache_bypass`, skip Valkey reads and still enforce `MaxInFlight`, `SourceRate`, authorization and local monotonic `MaxAge` (`now.Sub(sample) < MaxAge`). Rejects `client == nil && TrustedClock == true` fail-closed with `ErrConfig`.
* **Bounded work and isolation.** Borrows a non-blocking `syncx.Limit` slot before `GET` and before `DEL`, checks remaining request budget against `local.CallerReserve` and `proc.Done()` drain, and enforces `SourceRate`/`SourceBurst` before `load(ctx)` acquires a PostgreSQL connection.
* **Strict wire validation and repair.** Reads with `GetToBuffer`, classifies `cache_timeout`, `cache_tls`, `cache_auth` and `cache_error` without filling, and classifies `cache_miss`, `cache_empty`, `cache_stale` and `cache_invalid` (including oversized payloads above `MaxBytes` and unknown JSON members) with `fill = true` so the next request sees a repaired hit. Never caches errors or confirmed absence (`found == false`).
* **Authorization order.** Calls `authorize(ctx)` before `GET`, after a cache hit before the final age check, after `load(ctx)` before `SET` so revoked reads never populate Valkey, and again after `SET` completes (checking context cancellation and expiration) before the final freshness check without adding extra work on cache hits. Authorization errors stay distinct from `ErrUnavailable`.

## What the product decides

* **Projection and key scope.** Choose the delay-tolerant struct `T`, versioned key namespace (`env:service:display:v2:scope:visibility:locale:id`), `Codec.Format` and `Codec.Validate(key, value)` checking scope and domain invariants. Bump the namespace (without dual-read or a cache migrator) and retire old writers after wire-format, schema, visibility or history discontinuities.
* **Pool reservation and policy.** Configure `Postgres.MaxConns >= 2` and size `MaxInFlight < Postgres.MaxConns` (for example `min(2, MaxConns/2)`) so saturated fallback reads cannot starve writes, authoritative reads or `/readyz` on that process's shared pool. A `MaxConns == 1` pool provides no write or readiness isolation. Apportion per-process `SourceRate` and `Postgres.MaxConns` across the maximum overlapping replica count during rollouts.
* **Response headers and invalidation.** Serve responses with `web.NewNoStore` or an explicit `Cache-Control` policy so proxies do not add hidden TTL. Call `Invalidate(ctx, key)` only after `COMMIT` succeeds on a changed row and after the SQL connection is released.
* **When to bypass caching.** Go straight to the primary owner when reads participate in writes, require read-your-writes or monotonic reads, or when authorization itself requires a primary SQL round-trip alongside an inexpensive primary row lookup.

## Copy and verify

Copy `internal/platform/{endpoint,runtime,secretfile,tlsroots,redis}` and `deploy/valkey.conf` into the product module. Keep `examples/notes/integration`, `tests/fixtures/probe` and the `ImmutableSource` test mode outside production code. Unit tests in `cache_test.go` use `github.com/alicebob/miniredis/v2/server` as a test-only RESP server; production binaries do not link it, and omitting `_test.go` files keeps it out of the adopted `go.mod`.

```sh
go test -race -count=1 ./internal/platform/redis/...
```

With local Docker, verify real PostgreSQL 18.7 and Valkey 9.2.2 behavior (late `SET` bounded by `sampled_before_ms`, stale revision rejected by `Rename`, Valkey outage with independent write progress, recovery hit, DNS TLS and cache-less mode):

```sh
go test -race -count=1 -tags=integration -run '^TestCache$' ./tests/adoption
```
