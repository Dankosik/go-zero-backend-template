# Cache-aside

[Catalog](../../internal/platform/README.md) · [Valkey and Redis client](../../internal/platform/redis/README.md) · [Display cache package](../../internal/platform/redis/display/README.md) · [Research on read guarantees and cache loss](research/cache-aside.md)

The [display cache package](../../internal/platform/redis/display/cache.go) enforces freshness, admission, envelope validation and best-effort invalidation, while the [Notes caller](../../examples/notes/internal/notes/display.go) owns the projection, key scope, policy values and primary read. Cache only a small, public, explicitly delay-tolerant representation. The product owner decides whether even a brief stale response is acceptable after withdrawal. Read prices for purchase, inventory, permissions and command outcomes directly from their owners.

## What makes a hit usable

Authorize before lookup, recheck access after `GET` before the final age check and recheck access after a primary read before `SET` so revoked reads never populate Valkey. Check format, key echo, space, visibility, locale, ID, revision, title and sample time. Accept one JSON object within `MaxBytes` (4096 bytes in Notes). Oversized or malformed entries classify as `cache_invalid` and repair on fallback. Require trusted writers. A correctly shaped forged response cannot be detected by schema checks. Serve display responses with `Cache-Control: no-store` (or an explicit cache header policy) so intermediaries cannot add hidden TTL beyond `MaxAge`.

The fixture samples time before the fresh primary read. For a two-second bound, zero source lag and at most 25 ms clock error at either end, reserve 51 ms including millisecond rounding. Accept a strictly positive timestamp only when observed age is in [0, 1949) ms at the last service check. A late GET and a synchronous SET both consume this interval. TTL is for eviction. Use the remaining lifetime minus jitter, never zero. A late SET after a successful DEL can put an older value back for only the remainder of its original sample horizon. This path offers no monotonic read or read-your-write guarantee.

Without a defensible clock bound set `TrustedClock` to `false` or omit `Cache` altogether (`TrustedClock: true` without `Cache` fails closed). Both keep the display endpoint mounted in `cache_bypass` mode with the same admission limits, fresh primary `SELECT` and local monotonic `MaxAge` check. If freshness is still unknown, return 503. After data history or visibility changes, rotate the namespace and retire old writers before trusting cached data.

## Where work stops

Try one of `MaxInFlight` process-wide display slots (two in Notes, strictly less than `Postgres.MaxConns` so saturated display reads cannot starve writes or `/readyz`) before GET. Limit new primary attempts before `Acquire` to a per-process token bucket (20/s with burst two in Notes). These local exercise values apply per process. They provide no strict fleet-wide rate or reserved connection count. Account for overlap, new bursts at restart, background dialing and work still stopping after cancellation. Check both queue delay and actual starts. Evaluate [shared fills](research/request-coalescing.md#equivalent-for-which-operation) only if repeated work on the same expensive key becomes significant.

Distinguish a missing key, an empty value, a rejected entry and a connection error. Release SQL before SET. Attempt DEL only after a confirmed new edit, with a free slot and enough time. Failures and skips preserve the committed result. Never fill on a dependency error or absence. An observed drain suppresses new optional writes.

The owning service defines tenant and visibility scope, maximum staleness, invalidation after commit and whether a late fill may repopulate stale data. Use a generation or version check where stale repopulation violates the contract. Bypass the cache for authoritative price, inventory or replay decisions.

Prove bounded origin load during a cold burst, correct behavior on expiry and invalidation, recovery after cache failure and isolation between scopes. Measure hits, misses, errors and fallback saturation separately.
