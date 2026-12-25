# Architecture decision records

[Product vision](../vision.md) · [Roadmap](../roadmap.md) · [Technology choices](../technology.md) · [Implementation status](../roadmap.md#current-state)

These records state design choices and limits. Verify referenced code and tests before relying on a capability.

| Decision | Scope |
| --- | --- |
| [001 · go-zero](001-go-zero.md) | Prefer go-zero where it saves work; use native APIs and focused shared packages. |
| [Service runtime](foundation.md) | Isolate loopback commands from protected listeners; bound startup, check real operations, drain before cleanup. |
| [003 · Source ownership](003-distribution.md) | Adopt the full library or selected packages; share fixes inside a product and port selectively across products. |
| [004 · Contracts](004-contracts.md) | Own wire contracts; separate login, service identity, and current [resource access](../../tests/authorization.md), including replay. |
| [005 · Delivery](005-delivery-profile.md) | Use PostgreSQL, River, JetStream, and Inbox for durable obligations (supersedes provisional ADR 002). |
| [006 · Observability](006-observability.md) | Emit safe signals and reference dashboards/alerts; operators run the monitoring stack. |
| [007 · Releases](007-release.md) | Separate backend handoff from infrastructure deployment; products own data and consumer compatibility. |
| [008 · Cache](008-cache.md) | Use Valkey and direct go-redis for optional cache access. |
| [009 · Repository checks](009-repository.md) | Check portable packages as ordinary Go code; isolate external integration tests. |
| [010 · Builds](010-build.md) | Build one Go command and smoke-test Standalone, Invitations migrator, and Quotes/Rates RPC. |
| [011 · PostgreSQL](011-postgres.md) | Separate schema migrations from request serving; keep service-owned data and privileges. |

[Source ownership](003-distribution.md) and [backend handoff](007-release.md) govern scope. [Disposable probes](../technology.md#disposable-probes) record measured limits behind individual choices.
