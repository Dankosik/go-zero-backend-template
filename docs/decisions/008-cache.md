# ADR 008 — Optional Valkey cache for non-authoritative reads

## Decision

Use Valkey locally with a direct Redis-protocol client over a narrow key-value surface (`GET`, `SET` with TTL, `DEL`), strictly as an optional optimization for small, public, delay-tolerant display reads.

* **Never authoritative:** Optional caches never authorize writes, pricing, inventory reservations, permissions, or idempotent replay decisions. Services that do not need display caching omit cache configuration and credentials entirely.
* **Direct client over framework wrapper:** Use the native client directly so verified TLS (including strict DNS/IP SAN matching), explicit ACL credentials, retry caps, and request deadlines stay configurable and predictable—avoiding framework cache wrappers that disable TLS verification or hardcode hidden retries.
* **Bounded staleness and origin protection:** Enforce explicit freshness budgets derived from pre-read timestamps with trusted clock bounds, fail closed to bounded primary reads when cache or clock trust is absent, reserve origin connection capacity for writes and readiness during cache outages, and rotate cache namespaces rather than dual-reading across breaking payload changes.

## Trade-offs and reversal triggers

* Operator-supplied Redis remains a compatibility target subject to separate license and behavioral verification; never infer full parity from local Valkey checks.
* Shared request coalescing stays deferred until measured repeated expensive misses justify bounded registration, independent caller cancellation, and clean drain.
* Revisit the client choice if framework adapters gain strict TLS/retry/redaction controls, or if measured workloads require pipelining, clustering, or client-side tracking.

[Cache-aside study](../patterns/research/cache-aside.md) · [Request coalescing study](../patterns/research/request-coalescing.md)
