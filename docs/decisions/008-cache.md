# ADR 008 — Optional Valkey cache

**Status — accepted direction, 16 December 2026.** Platform maintainers own client defaults and the compatibility matrix. Service owners own key scope, freshness and fallback.

## Decision

Keep the proposed `redis` capability name. Use Valkey for local provisioning and direct go-redis for a narrow common protocol surface. Allow an operator-managed Redis deployment after compatibility tests and license review. Services without the capability require neither. An optional cache cannot authorize a price, payment or replay.

## Alternatives and consequences

[Licensing, client source and pause tests](../technology.md#optional-cache) favor a permissive server profile and explicit TLS and retry controls. The standalone framework adapter currently fails those controls. Both tested direct clients recovered from a pause. The comparison gives no performance ranking. Reuse the framework when it meets the controls or reconsider the client for verified cluster, tracking or pipelining needs.

Test certificate rejection, stale fills, invalidation, bounded load and visibility isolation. If the origin cannot absorb [bounded fallback](../patterns/research/cache-aside.md#who-limits-fallback), shed excess reads or define a separate availability contract before making the cache mandatory.
