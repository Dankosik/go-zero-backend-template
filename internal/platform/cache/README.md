# Cache-aside

[Catalog](../README.md) · [Valkey and Redis client](../redis/README.md) · [Catalog service](../../../services/catalog/README.md) · [Research on read guarantees and cache loss](../../../docs/patterns/research/cache-aside.md)

The [display implementation](../../../tests/adoption/testdata/notes/display/services/notes/internal/repository/display.go) belongs to one service. It caches only a small, public, explicitly delay-tolerant representation. The product owner decides whether even a brief stale response is acceptable after withdrawal. Read prices for purchase, inventory, permissions and command outcomes directly from their owners.

## What makes a hit usable

Authorize before lookup and recheck access after waiting. Check format, space, visibility, locale, ID, revision, title and sample time. Accept one JSON object within 4096 bytes. Require trusted writers. A correctly shaped forged response cannot be detected by schema checks.

The fixture samples time before the fresh primary read. For a two-second bound, zero source lag and at most 25 ms clock error at either end, reserve 51 ms including millisecond rounding. Accept a strictly positive timestamp only when observed age is in [0, 1949) ms at the last service check. A late GET and a synchronous SET both consume this interval. TTL is for eviction. Use the remaining lifetime minus jitter, never zero. A late SET after a successful DEL can put an older value back. This path offers no monotonic read or read-your-write guarantee.

Without a defensible clock bound set TrustedClock to false. Keep admission in place, use a fresh primary SELECT and enforce elapsed time locally. If freshness is still unknown, return 503. After data history or visibility changes, rotate the namespace and retire old writers before trusting cached data.

## Where work stops

Try one of two process-wide display slots before GET. Limit new primary attempts before Acquire to a 20/s token bucket with burst two. These local exercise values apply per process. They provide no strict fleet-wide rate or reserved connection count. Account for overlap, new bursts at restart, background dialing and work still stopping after cancellation. Check both queue delay and actual starts. Evaluate [shared fills](../../../docs/patterns/research/request-coalescing.md#equivalent-for-which-operation) only if repeated work on the same expensive key becomes significant.

Distinguish a missing key, an empty value, a rejected entry and a connection error. Release SQL before SET. Attempt DEL only after a confirmed new edit, with a free slot and enough time. Failures and skips preserve the committed result. Never fill on a dependency error or absence. An observed drain suppresses new optional writes.

The owning service defines tenant and visibility scope, maximum staleness, invalidation after commit and whether a late fill may repopulate stale data. Use a generation or version check where stale repopulation violates the contract. Bypass the cache for authoritative price, inventory or replay decisions.

Prove bounded origin load during a cold burst, correct behavior on expiry and invalidation, recovery after cache failure and isolation between scopes. Measure hits, misses, errors and fallback saturation separately.
