# Valkey and Redis connectivity

[Catalog](../README.md) · [Cache policy](../cache/README.md)

Use direct go-redis with Valkey locally. The `redis` capability also targets operator-supplied Redis for the tested command subset. [ADR 008](../../../docs/decisions/008-cache.md) records licensing and framework trade-offs. The service supplies a trusted endpoint, credential reference, key namespace and operation budget.

Set `MaintNotificationsConfig.Mode` to `maintnotifications.ModeDisabled` for portability, `ContextTimeoutEnabled=true`, `MaxRetries=-1` and `DialerRetries=1`. Bound dialing, pool wait, reads and writes. Make retries explicit. A lost reply to a counter increment can hide a completed mutation. Never replay a non-idempotent command blindly. Distinguish a missing key from an outage and emit bounded connection and command metrics without keys or values.

Exercise a hit, miss, paused server, recovery, failed certificate verification and shutdown. An unavailable cache allows bounded fallback. A mandatory coordination use case needs its own failure policy. Keep durable work out of an evictable cache.
