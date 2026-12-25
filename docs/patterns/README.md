# Pattern catalog

[Architecture](../architecture/README.md) · [Roadmap](../roadmap.md) · [Examples](../../examples/README.md)

Use the smallest form that enforces the guarantee: configure a mature mechanism first, extract a package for repeated coordination, or write a worked example for a business rule. Priorities express design intent, not implementation: **P0** baseline reliability, **P1** concrete use case, **P2** proven payoff.

| Pattern | Priority | Delivery form and acceptance question |
| --- | --- | --- |
| [Transactional Outbox](research/transactional-outbox.md) | P0 | [Publication package](../../internal/platform/outbox/README.md). Can a commit lose publication? |
| [Transactional Inbox](research/transactional-inbox.md) | P0 | [Inbox package](../../internal/platform/inbox/README.md). Can redelivery repeat an effect after lost ACK? |
| [Request idempotency](research/request-idempotency.md) | P0 | [Mechanics & policy](../../internal/platform/idempotency/README.md). Can another replica replay without repeating effects? |
| [Cache-aside](cache-aside.md) | P0 | Public display. [Are staleness and fallback load bounded?](research/cache-aside.md) |
| [Retry with backoff](research/retry-with-backoff.md) | P0 | Attempt-owner config. Are retries safe, jittered, and bounded across layers? |
| [Circuit breaker](research/circuit-breaker.md) | P0 | Framework config. Can an open downstream circuit block local replay? |
| [Graceful shutdown](research/graceful-shutdown.md) | P0 | Lifecycle order. Does drain keep work recoverable and dependencies open until last use? |
| [Timeout budget](research/timeout-budget.md) | P0 | Deadline policy. Does a child call leave budget to persist? |
| [Dead-letter handling](research/dead-letter-handling.md) | P0 | [Broker](../../internal/platform/jetstream/README.md) & runbook. Who recovers exhausted deliveries pre-expiry without repeating effects? |
| [Optimistic locking](research/optimistic-locking.md) | P1 | Repository example. Are stale revisions rejected, and can concurrent writes break shared rules? |
| [Cursor pagination](research/cursor-pagination.md) | P1 | Query/API example. How do clients resume across ties and writes, and on which view? |
| [Bulkhead](research/bulkhead.md) | P1 | Admission caps & pools. Which requests meet deadlines when another workload saturates a dependency? |
| [Request coalescing](research/request-coalescing.md) | P1 | Cache policy. Can concurrent misses share work across cancel and auth scopes? |
| [Distributed lock](research/distributed-lock.md) | P1 | Example when local constraints fail. Can a stale holder write post-lease? |
| [Saga choreography](research/saga-choreography.md) | P1 | Hypothetical checkout. What evidence lets Inventory release the matching hold after payment failure? |
| Saga orchestration | P2 | Alternative example. Can a restarted coordinator resume compensation from durable state? |
| CQRS | P2 | Separate projection. Can readers detect lag and rebuild safely? |
| Event sourcing | P2 | Dedicated model. Can events rebuild state across schema evolution? |
| Change data capture | P2 | Alternative relay. Can ops recover offsets and bound retained DB logs? |
| Multi-tenancy | P2 | Isolation profile. Do reused pools, caches, events, and jobs hold tenant boundaries? |
| Feature flags | P2 | Release policy. Are safe default, rollout owner, rollback, and removal date set? |

Adopt needed patterns only; extract shared code when two callers share an invariant and recovery semantics.
