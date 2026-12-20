# Pattern catalog

[Architecture](../architecture/README.md) · [Roadmap](../roadmap.md) · [Reference workflow](../../services/README.md)

Choose the smallest delivery form that teaches and enforces the guarantee. Configure a mature mechanism first. Use a package for repeated coordination. Use a worked service example when the essential decision is a business rule.

Priorities express design intent. P0 covers baseline reliability, P1 needs a concrete use case, and P2 needs evidence that the extra architecture pays for itself. No row is a claim of implementation.

| Pattern | Priority | Delivery form and acceptance question |
| --- | --- | --- |
| [Transactional Outbox](research/transactional-outbox.md) | P0 | [Publication package](../../internal/platform/outbox/README.md). Can a committed change lose its publication obligation? |
| [Transactional Inbox](research/transactional-inbox.md) | P0 | [Inbox package](../../internal/platform/inbox/README.md). Can redelivery repeat a local effect after a lost ACK? |
| [Request idempotency](research/request-idempotency.md) | P0 | [Shared mechanics and service policy](../../internal/platform/idempotency/README.md). Can a retry on another replica recover the original result without repeating the effect? |
| [Cache-aside](../../internal/platform/cache/README.md) | P0 | Service-owned public display. [Are stale reads and fallback load bounded?](research/cache-aside.md) |
| [Retry with backoff](research/retry-with-backoff.md) | P0 | Configure the owner of each attempt. Are retries safe, jittered and bounded without multiplying across layers? |
| [Circuit breaker](research/circuit-breaker.md) | P0 | Framework configuration. Can an open downstream circuit block an otherwise local replay? |
| [Graceful shutdown](research/graceful-shutdown.md) | P0 | Framework lifecycle and resource ordering. Can a replica leave unfinished work recoverable and keep dependencies open until their last use? |
| [Timeout budget](research/timeout-budget.md) | P0 | Shared deadline policy. Does a child call leave time for the parent to persist a result? |
| [Dead-letter handling](research/dead-letter-handling.md) | P0 | [Broker integration](../../internal/platform/jetstream/README.md) and runbook. Who owns an exhausted delivery, and can they recover it before expiry without repeating an effect? |
| [Optimistic locking](research/optimistic-locking.md) | P1 | Repository example. Is a stale revision rejected without overwriting the winner? Can two accepted writes break a shared rule? |
| [Cursor pagination](research/cursor-pagination.md) | P1 | Query and API example. How does a client resume across ties and concurrent changes, and which view does it read? |
| [Bulkhead](research/bulkhead.md) | P1 | Admission limits and separate pools or queues. Which requests still finish on time when another workload saturates a shared dependency? |
| [Request coalescing](research/request-coalescing.md) | P1 | Cache policy. Can concurrent misses share work safely across cancellation and authorization scopes? |
| [Distributed lock](research/distributed-lock.md) | P1 | Worked example if local constraints cannot coordinate ownership. Can a stale holder still write after lease expiry? |
| [Saga choreography](research/saga-choreography.md) | P1 | [Shop checkout](../../services/README.md#two-independent-milestones). What evidence lets Inventory release the matching reservation after a payment failure? |
| Saga orchestration | P2 | Alternative example. Can a coordinator restart and resume compensation from durable state? |
| CQRS | P2 | Separate projection example. Can a reader detect lag and rebuild safely? |
| Event sourcing | P2 | Dedicated model. Can historical events reconstruct state through schema evolution? |
| Change data capture | P2 | Alternative relay. Can operations recover offsets and bound retained database logs? |
| Multi-tenancy | P2 | Isolation profile. Do reused connections, caches, events and jobs preserve tenant boundaries? |
| Feature flags | P2 | Release policy. Is there a safe default, rollout owner, rollback and removal date? |

A shop demonstration of one approach does not require every generated product to adopt it. Revisit extraction only when two callers share the same invariant and recovery semantics.
