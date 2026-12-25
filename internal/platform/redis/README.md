# Valkey and Redis connectivity

[Catalog](../README.md) · [Display cache](display/README.md) · [Cache policy](../../../docs/patterns/cache-aside.md) · [ADR 008](../../../docs/decisions/008-cache.md)

Direct `go-redis 9.24.1` ([client.go](client.go)), [display cache-aside](display/README.md), and [Valkey 9.2.2](../../../deploy/valkey.conf) (independent of PostgreSQL). `Redis 8.12.2` is unqualified; requires separate qualification and operator approval.

## Endpoint, TLS, and ACL

* One client per process, endpoint, login, and trust policy; copy [endpoint](../endpoint/endpoint.go), [secretfile](../secretfile/secret.go), [tlsroots](../tlsroots/roots.go).
* `Address`: approved lowercase DNS or canonical non-wildcard IP + nonzero port; verifies DNS/IP SAN over TLS.
* DB `0`, operator-owned `users.acl` ([disposable setup](../../../tests/adoption/cache_test.go)): disable `default`, reset app user, grant only `GET`/`SET`/`DEL` on prefix, provision random password separately. No secrets in YAML, args, source, images, or diagnostics.

## Defaults

| Setting | Behavior |
| --- | --- |
| `MaintNotificationsConfig.Mode` | `maintnotifications.ModeDisabled` (portability; no maintenance negotiation) |
| `ContextTimeoutEnabled` | `true`; identity announcements and raw library logging disabled |
| `MaxRetries` / `DialerRetries` | `-1` (foreground retries off; recovery dials possible) / `1` (`HELLO`/`AUTH`/TLS count in first budget). Explicit retries only — never blindly replay non-idempotent commands (e.g. counter increments). |
| Pool & timeouts | Pool/active cap = `MaxConns` (no separate pipeline cap). Starter: **15 ms** pool wait, **100 ms** dial, **120 ms** read, **90 ms** write (display sets tighter child budgets + response reserve; tune via cold-conn/outage tests). |
| Local Valkey | **32 MiB** eviction in **128 MiB** RAM, `allkeys-lru`, no persistence — disposable payloads only, never coordination or durable work. |

## Rotation, errors, and checks

* Running processes keep prior trust on rotation; [credential exercise](../../../tests/data.md#process-failures) checks new conns reject retired CA/password (keep source limits active).
* Classify `cache_tls`, `cache_auth`, `cache_timeout`, `cache_error` separately from misses; emit bounded metrics without driver text, keys, or values.
* Test hit, miss, paused server, recovery, TLS failure, shutdown. Unavailable cache allows bounded fallback; mandatory coordination needs its own policy.
