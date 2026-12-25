# Distributed pattern studies

[Architecture](../architecture/README.md) · [Decisions](../decisions/README.md) · [Technology stack](../technology.md)

These architectural studies examine failure modes, invariants, and trade-offs behind common backend reliability patterns. They focus on timeless distributed-systems mechanics—independent of specific files, packages, or library versions—so teams can choose the smallest mechanism that enforces each guarantee.

## Durability and messaging

| Pattern | Core question |
| --- | --- |
| [Transactional Outbox](research/transactional-outbox.md) | Can a committed database write lose its publication obligation or emit phantom events on rollback? |
| [Transactional Inbox](research/transactional-inbox.md) | Can redelivery after a lost acknowledgement repeat a committed consumer side effect? |
| [Dead-letter handling](research/dead-letter-handling.md) | Who retains and recovers exhausted deliveries before expiry without repeating effects or hiding systemic faults? |
| [Saga choreography](research/saga-choreography.md) | What durable evidence lets independent services confirm, hold under uncertainty, or compensate safely? |

## Consistency and concurrency

| Pattern | Core question |
| --- | --- |
| [Request idempotency](research/request-idempotency.md) | Can a client retry across replicas or lost commit replies without repeating side effects or leaking conflicts? |
| [Optimistic locking](research/optimistic-locking.md) | Are stale revisions rejected cleanly, and where do single-entity versions fail across shared constraints? |
| [Distributed lock](research/distributed-lock.md) | When local database constraints are insufficient, how does the protected resource fence stale lease holders? |
| [Cursor pagination](research/cursor-pagination.md) | How do clients resume deterministically across ties, deletes, and concurrent writes? |

## Resilience, caching, and lifecycle

| Pattern | Core question |
| --- | --- |
| [Timeout budget](research/timeout-budget.md) | Does every outbound call leave enough remaining budget to persist state and reply? |
| [Retry with backoff](research/retry-with-backoff.md) | Are retries bounded, jittered, safe to repeat, and owned at a single layer? |
| [Circuit breaker](research/circuit-breaker.md) | Can a tripped downstream circuit accidentally block healthy local paths such as idempotent replay? |
| [Bulkhead](research/bulkhead.md) | Which workloads stay within deadlines when a neighbor saturates a shared dependency? |
| [Cache-aside](research/cache-aside.md) | Are staleness bounds, authorization boundaries, and cache-miss fallback load explicitly bounded? |
| [Request coalescing](research/request-coalescing.md) | Can concurrent cache misses share work safely across caller cancellations and authorization scopes? |
| [Graceful shutdown](research/graceful-shutdown.md) | Does draining stop admission first, keep unfinished work recoverable, and hold dependencies open until last use? |

Adopt only the patterns a service's failure model requires; prefer configuring a mature mechanism or database constraint before adding coordination infrastructure.
