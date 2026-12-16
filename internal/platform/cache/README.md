# Cache-aside

[Catalog](../README.md) · [Valkey and Redis client](../redis/README.md) · [Catalog service](../../../services/catalog/README.md) · [Research on read guarantees and cache loss](../../../docs/patterns/research/cache-aside.md)

Read a versioned key. On a miss, [coalesce compatible concurrent fills](../../../docs/patterns/research/request-coalescing.md#equivalent-for-which-operation) for that key and cap concurrent requests to the authority. Cache a successful result with bounded TTL jitter. Use short negative caching only for confirmed absence when the service accepts that freshness cost. Never cache a dependency outage as absence.

The owning service defines tenant and visibility scope, maximum staleness, invalidation after commit and whether a late fill may repopulate stale data. Use a generation or version check where stale repopulation violates the contract. Bypass the cache for authoritative price, inventory or replay decisions.

Prove bounded origin load during a cold burst, correct behavior on expiry and invalidation, recovery after cache failure and isolation between scopes. Measure hits, misses, errors and fallback saturation separately.
