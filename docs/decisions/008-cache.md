# ADR 008 — Optional Valkey cache for non-authoritative reads

## Decision

Use Valkey locally with a direct Redis-protocol client over a narrow key-value surface (`GET`, `SET` with TTL, `DEL`), strictly as an optional optimization for small, public, delay-tolerant display reads.

* **Never authoritative:** Optional caches never authorize writes, pricing, inventory reservations, permissions, or idempotent replay decisions. Services that do not need display caching omit cache configuration and credentials entirely, and service readiness depends only on primary storage.
* **Direct client over framework wrapper:** Use a direct Redis-protocol client so verified TLS (including strict DNS/IP SAN matching and explicit trust roots), explicit ACL credentials, pool and operation timeouts, and single-attempt retry bounds stay configurable and predictable—avoiding framework wrappers that weaken TLS verification or hide retries.
* **Simple cache-aside with fail-open reads:** Keep cache-aside logic local to the caller over `GET`, short-TTL `SET`, and best-effort `DEL` on committed mutations. Coalesce concurrent misses in-process (`singleflight`) with independent caller cancellation and bounded primary-read deadlines, fail open to primary storage on cache errors, timeouts, or invalid payloads, close cache clients before primary pools during shutdown, and rotate cache key namespaces rather than dual-reading across breaking payload changes.

## Trade-offs and reversal triggers

* Operator-supplied Redis remains a compatibility target subject to separate license and behavioral verification; never infer full parity from local Valkey checks.
* Short server-side TTLs trade away strict cross-node clock-bounded freshness envelopes in exchange for dramatically simpler, dependency-light cache-aside code; revisit only if a concrete product contract requires cryptographic or timestamped freshness proofs on cached display reads.
* Revisit the client choice if framework adapters gain strict TLS/retry/redaction controls, or if measured workloads require pipelining, clustering, or client-side tracking.

[Cache-aside study](../patterns/research/cache-aside.md) · [Request coalescing study](../patterns/research/request-coalescing.md)
