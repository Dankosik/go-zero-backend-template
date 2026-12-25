# Cache-aside

[Catalog](../../internal/platform/README.md) · [Valkey/Redis client](../../internal/platform/redis/README.md) · [Display cache package](../../internal/platform/redis/display/README.md) · [Research](research/cache-aside.md)

[`display.Cache[T]`](../../internal/platform/redis/display/README.md) owns Go mechanics (authorization ordering, `GET`/`SET`/`DEL`, `cache_invalid`/wire errors, SQL release, drain suppression). Callers (e.g., [Notes](../../examples/notes/internal/notes/display.go)) own projection, key scope, policy values, and primary reads. Cache only small, public, delay-tolerant display data (product owners decide post-withdrawal staleness); bypass for purchase prices, inventory, permissions, and command/replay decisions.

## Policy rules

* **Validation & headers:** Check format, key echo, space, visibility, locale, ID, revision, title, and sample time on one JSON object `<= MaxBytes` (`4096` B in Notes). Require trusted writers (schema checks miss forged valid payloads); serve `Cache-Control: no-store` (or explicit policy) so proxies add no hidden TTL.
* **Freshness derivation:** Sample time pre-read: `2 s` bound, `0` source lag, `<= 25 ms` clock skew/end → `51 ms` reserve (incl. ms rounding) → accept strictly positive timestamps only in `[0, 1949) ms` at final check (late `GET` + sync `SET` spend this budget). Eviction TTL = remaining minus jitter (`> 0`); late `SET` after `DEL` stays within its original horizon. No monotonic/read-your-write guarantee; use version checks if stale repopulation violates the contract.
* **Bypass & rotation:** Without a defensible clock bound, set `TrustedClock: false` or `Cache: nil` (`TrustedClock: true` without `Cache` fails closed) → `cache_bypass` with local monotonic `MaxAge` (`503` on unknown freshness). Rotate namespace on wire/schema/history/visibility breaks and retire old writers instead of dual-reading or migrating (Notes: `local:notes:display:v1:...` → `v2:...`).

## Admission, sizing, and verification

* **Notes `MaxInFlight`** (`displaySlots` in `examples/notes/internal/notes/display.go`, used by `NewPreview` and `NewServiceContext`):
  * `Postgres.MaxConns >= 2`: `min(2, MaxConns/2)` (`1` for `2–3`, `2` for `>= 4`), reserving `>= 1` conn for writes, authoritative reads, and `/readyz` during Valkey outage or `Cache == nil`.
  * `Postgres.MaxConns == 1`: unisolated single-slot test mode (`1` slot; no isolation against `50 ms` `Acquire` or `150 ms` `/readyz`).
  * `ImmutableSource` (no PostgreSQL): `2`.
* **Per-process rate cap:** Pre-`Acquire` token bucket (`20/s`, burst `2` in Notes) is **per process only** (no fleet QPS cap, total PG conn budget, or cross-replica fairness). Size `Postgres.MaxConns` and `SourceRate` for rollout overlap, cold restarts, dialing, and post-cancel work; watch queue delay + starts; evaluate [shared fills](research/request-coalescing.md#equivalent-for-which-operation) only on measured repeated expensive misses.
* **Verification:** Prove bounded cold-burst origin load, expiry/invalidation, outage recovery, and scope isolation; track hits, misses, errors, and fallback saturation separately.
