# ADR 008 — Optional Valkey cache

**Status — accepted direction, 16 December 2026.** Platform maintainers own client defaults and compatibility; service owners own key scope, freshness, and fallback.

## Decision

* **Server and client:** Use Valkey locally and direct [go-redis](../../internal/platform/redis/README.md) (DNS/non-wildcard IP TLS via `endpoint.Target`) over a narrow protocol surface; operator-managed Redis requires separate compatibility and license review. Services without caching need neither, and optional caches never authorize price, payment, or replay.
* **Display reuse:** Use [`redis/display`](../../internal/platform/redis/display/README.md) only with explicit stale allowance, trusted clocks, and bounded origin; services own [display policy](../../examples/notes/internal/notes/display.go) (projection, key scope, `MaxAge`, auth, queries, pool reserve). Omitting `Cache` runs `cache_bypass` primary reads ([exercises](../../tests/data.md#optional-display)).
* **Deferred:** Separate client flag and shared request coalescing await an independent consumer or measured need.

## Alternatives and consequences

* [Optional cache](../technology.md#optional-cache) details licensing, explicit TLS/retry controls (missing in go-zero's standalone adapter), and pause recovery without performance ranking. Revisit go-zero's adapter if it meets those controls, or another client for cluster, tracking, or pipelining.
* Test certificate rejection, stale fills, invalidation, bounded load, and visibility isolation. If the origin cannot absorb [bounded fallback](../patterns/research/cache-aside.md#who-limits-fallback), shed reads or define a separate availability contract before requiring cache.
