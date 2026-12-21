# Architecture decision records

[Product vision](../vision.md) · [Roadmap](../roadmap.md) · [Technology choices](../technology.md) · [Implementation status](../roadmap.md#current-state)

These records state design choices and their limits. Check the referenced implementation and results before relying on a capability.

| Decision | Scope |
| --- | --- |
| [001 · go-zero](001-go-zero.md) | Prefer the framework where it saves work. Use native APIs and focused shared packages. |
| [Service runtime](foundation.md) | Separate anonymous loopback commands from protected listeners. Bound startup, check actual operations and finish admitted work before cleanup. |
| [003 · Source ownership](003-distribution.md) | Each product owns the source it takes. No custom project assembly, centralized updates or template compatibility window. |
| [004 · Contracts](004-contracts.md) | Own wire contracts explicitly. Distinguish login, service identity and current [resource access](../../tests/authorization.md), including replay. |
| [005 · Delivery](005-delivery-profile.md) | Use PostgreSQL, River, JetStream and Inbox where durable obligations require them. This decision replaces [002](002-delivery.md). |
| [006 · Observability](006-observability.md) | Supply safe signals and application monitoring definitions. Operators run the monitoring stack. |
| [007 · Releases](007-release.md) | Separate backend handoff from infrastructure deployment. The product owns compatibility for its data and consumers. |
| [008 · Cache](008-cache.md) | Use Valkey and direct go-redis for optional cache access. |
| [009 · Repository checks](009-repository.md) | Verify command identity, image behavior and the implemented handoff. |
| [010 · Builds](010-build.md) | Isolate image contexts and delegate builds to Buildx Bake. |
| [011 · PostgreSQL](011-postgres.md) | Separate schema changes from request processing. Preserve service ownership of data and privileges. |

[Source ownership](003-distribution.md) and [the backend handoff](007-release.md) govern scope. [Prior experiments](evidence.md) explain individual choices within their measured limits.
