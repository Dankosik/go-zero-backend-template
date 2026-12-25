# Display cache-aside

[Valkey and Redis client](../README.md) · [Cache policy](../../../../docs/patterns/cache-aside.md) · [Worked caller](../../../../examples/notes/internal/notes/display.go)

`display.Cache[T]` caches small, explicitly delay-tolerant public views backed by primary PostgreSQL ([Cache policy](../../../../docs/patterns/cache-aside.md) for rationale). Never use for permissions, checkout prices, inventory availability, idempotent replay, or payment reconciliation; bypass when reads join writes, require read-your-writes/monotonic reads, or auth already queries primary SQL beside a cheap lookup.

## Contract (`display.Cache[T]`)

* **Freshness:** Samples `time.Now()` pre-`load(ctx)`; `limit = MaxAge - 2*ClockError - 1ms`; rejects zero/future/expired timestamps on lookup and post-reauth. Sets `PX`/`EX` to remaining lifetime minus `0..10%` jitter; skips `SET` if remaining `<= 0` (no immortal keys).
* **Degradation:** `nil` `*goredis.Client` (`TrustedClock: false`) or live client with `TrustedClock: false` emits `cache_bypass`, skips Valkey reads, still enforces `MaxInFlight`, `SourceRate`, auth, monotonic `MaxAge` (`now.Sub(sample) < MaxAge`). `client == nil && TrustedClock == true` returns `ErrConfig`.
* **Isolation:** Non-blocking `syncx.Limit` slot pre-`GET`/`DEL`; checks budget vs `local.CallerReserve` and `proc.Done()`; enforces `SourceRate`/`SourceBurst` before `load(ctx)` acquires PostgreSQL.
* **Wire (`GetToBuffer`):** Non-filling: `cache_timeout`, `cache_tls`, `cache_auth`, `cache_error`. Filling (`fill = true`): `cache_miss`, `cache_empty`, `cache_stale`, `cache_invalid` (`> MaxBytes`, unknown JSON fields). Never caches errors or absence (`found == false`).
* **4-point `authorize(ctx)`:** (1) pre-`GET`, (2) post-hit pre-age check, (3) post-`load(ctx)` pre-`SET` (revoked reads never fill), (4) post-`SET` (checks ctx cancel/expiry) pre-freshness check (no extra hit work). Auth errors stay distinct from `ErrUnavailable`.

## Caller responsibilities

* **Key & codec:** `T`, versioned namespace (`env:service:display:v2:scope:visibility:locale:id`), `Codec.Format`, `Codec.Validate(key, value)`. Bump namespace and retire old writers on wire/schema/visibility/history discontinuities (no dual-read/migrator).
* **Pool:** `Postgres.MaxConns >= 2` and `MaxInFlight < Postgres.MaxConns` (e.g. `min(2, MaxConns/2)`) to avoid starving writes, authoritative reads, or `/readyz` (`MaxConns == 1` has no isolation). Apportion `SourceRate`/`MaxConns` across max overlapping rollout replicas.
* **Headers & invalidation:** `web.NewNoStore` or explicit `Cache-Control`; call `Invalidate(ctx, key)` only post-`COMMIT` on changed rows after releasing the SQL conn.

## Copy and verify

Copy `internal/platform/{endpoint,runtime,secretfile,tlsroots,redis}` + `deploy/valkey.conf`; exclude `examples/notes/integration`, `tests/fixtures/probe`, `ImmutableSource`. `cache_test.go` uses `github.com/alicebob/miniredis/v2/server` (test-only; unlinked in prod; omit `_test.go` to keep out of `go.mod`).

```sh
go test -race -count=1 ./internal/platform/redis/...
# Docker (PG 18.7 + Valkey 9.2.2: sampled_before_ms late SET, stale Rename, outage writes, recovery hit, DNS TLS, cache-less):
go test -race -count=1 -tags=integration -run '^TestCache$' ./tests/adoption
```
