# Valkey and Redis connectivity

[Catalog](../README.md) · [Display cache](display/README.md) · [Cache policy](../../../docs/patterns/cache-aside.md)

Use the [direct go-redis 9.24.1 client](client.go), [display cache-aside mechanism](display/README.md) and [Valkey 9.2.2 configuration](../../../deploy/valkey.conf). PostgreSQL is an independent choice. [ADR 008](../../../docs/decisions/008-cache.md) explains the client and license decision. Redis 8.12.2 requires separate qualification and operator approval before claiming compatibility.

One process owns one client per endpoint, login and trust policy. Copy [endpoint](../endpoint/endpoint.go), [secretfile](../secretfile/secret.go) and [tlsroots](../tlsroots/roots.go) with this package: `Address` accepts one approved lowercase DNS name or canonical non-wildcard IP with a nonzero port and verifies the matching DNS or IP SAN over TLS. Use DB 0 and a separate display ACL. Configure the local server with the trusted CA, certificate and key and an operator-owned users.acl. Disable the anonymous default user. Reset the application user, grant only GET, SET and DEL for its prefix and provision a random password separately. The [disposable setup](../../../tests/adoption/cache_test.go) uses a separate operator. Keep secrets out of YAML, arguments, source, images and diagnostics.

The foreground command has retries disabled and one dial attempt. The client can initiate recovery dials after failures. HELLO, AUTH and TLS establishment consume part of the first command budget. Disable identity announcements, maintenance negotiation and raw library logging. The connection pool and active cap follow MaxConns. There is no separate pipeline capacity. Start with a 15 ms pool wait, 100 ms dial, 120 ms read and 90 ms write timeout. The display operation sets tighter child deadlines and a response reserve. Tune these limits with the cold connection and outage tests.

Use the isolated cache only for disposable payloads. The local profile has a 32 MiB eviction threshold within 128 MiB of container memory, allkeys-lru and no persistence. Never store coordination or durable obligations there.

On rotation expect the old process to retain its configured trust. The [credential exercise](../../../tests/data.md#process-failures) checks that a new connection rejects a retired CA or password. Distinguish `cache_tls` from `cache_auth`, `cache_timeout` and other `cache_error` reads. Recheck the operator's certificate chain, IP SAN and login rules without exposing driver text. Keep the source limits active while replacing processes.

Set `MaintNotificationsConfig.Mode` to `maintnotifications.ModeDisabled` for portability, `ContextTimeoutEnabled=true`, `MaxRetries=-1` and `DialerRetries=1`. Bound dialing, pool wait, reads and writes. Make retries explicit. A lost reply to a counter increment can hide a completed mutation. Never replay a non-idempotent command blindly. Distinguish a missing key from an outage and emit bounded connection and command metrics without keys or values.

Exercise a hit, miss, paused server, recovery, failed certificate verification and shutdown. An unavailable cache allows bounded fallback. A mandatory coordination use case needs its own failure policy. Keep durable work out of an evictable cache.
