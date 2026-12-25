# Architecture decision records

[Product vision](../vision.md) · [Architecture](../architecture/README.md) · [Technology stack](../technology.md)

These records capture lasting architectural choices, ownership boundaries, and reversal triggers. Implementation details, pinned versions, and concrete configurations live in the code and manifests.

| Decision | Summary |
| --- | --- |
| [001 · go-zero](001-go-zero.md) | Prefer go-zero where it saves work; keep native Go and protocol APIs directly accessible. |
| [003 · Source ownership](003-distribution.md) | Products own the copied platform source directly—no central SDK, custom generator, or template compatibility contract. |
| [004 · Contracts and identity](004-contracts.md) | Own wire contracts with standard generators; separate user auth, browser sessions, service mTLS, delegation, and replay checks. |
| [005 · Durable delivery](005-delivery-profile.md) | Use PostgreSQL, River, NATS JetStream, and Transactional Inbox for durable jobs and independent events (supersedes provisional ADR 002). |
| [006 · Observability](006-observability.md) | Emit probes and allowlisted structured logs by default; keep OTLP export optional and non-blocking; infrastructure owns monitoring stacks. |
| [007 · Backend handoff](007-release.md) | Separate backend delivery from infrastructure operations; evolve schemas expand-first and prefer forward repair over unsafe rollbacks. |
| [008 · Optional cache](008-cache.md) | Use Valkey and direct Redis client calls strictly for non-authoritative, delay-tolerant display reads. |
| [009 · Repository boundaries](009-repository.md) | Keep portable packages as ordinary Go code with automated import-boundary checks and isolated integration harnesses. |
| [010 · Container build](010-build.md) | Build any selected Go command through one parameterized non-root Dockerfile with externalized configuration and secrets. |
| [011 · PostgreSQL ownership](011-postgres.md) | Isolate one database per service, separate runtime and migration roles, use native transactions, and run schema migrations out of band. |
| [012 · Service runtime](012-runtime.md) | Enforce strict config validation, protected TLS/mTLS defaults, bounded admission and budgets, accurate probes, and ordered graceful shutdown. |
