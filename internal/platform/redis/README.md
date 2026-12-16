# Redis connectivity

[Catalog](../README.md) · [Cache policy](../cache/README.md)

Use a direct go-redis client where verified TLS, deadlines and retry control require it. Review the resolved go-zero adapter before accepting its defaults. The service supplies a trusted endpoint, credential reference, key namespace and operation budget.

Bound dialing, pool wait, reads and writes. Make retries explicit. A lost reply to a counter increment can hide a completed mutation. Never replay a non-idempotent command blindly. Distinguish a missing key from an outage and emit bounded connection and command metrics without keys or values.

Exercise a hit, miss, paused server, recovery, failed certificate verification and shutdown. Redis is optional for cache users. A mandatory coordination use case needs its own failure policy. Keep durable work out of an evictable cache.
