# ADR 001 — Prefer go-zero when it reduces work

## Decision

Prefer [go-zero](https://github.com/zeromicro/go-zero) as the Go service foundation while starting from native Go, framework, and protocol-library APIs. Choose the simplest option meeting caller behavior and keep one default per need:

* **HTTP and RPC:** Check go-zero conventions, config, and extension points first; use stdlib or a specialist library directly when it fits better or avoids unsafe framework defaults.
* **Shared packages:** Share repeated setup (logging, pools, telemetry, trust) without hiding native types—for example, expose native database pools and transactions so callers keep transaction boundaries visible.
* **Coordination:** Centralize technical mechanics such as post-write publication and deduplication; leave domain rules, payloads, and failure policies to the owning service.
* **Generation:** Use standard contract generators for derived wire bindings and [source ownership](003-distribution.md) for everything else.

## Trade-offs

* Wrappers that mirror a library's full API complicate upgrades and incident diagnosis. Shared abstractions earn their place only by eliminating repeated technical failure handling; a second implementation requires a distinct use case.
* Revisit framework choices whenever maintaining overrides around framework defaults costs more than the boilerplate the framework removes.

[Runtime defaults](012-runtime.md) · [Architecture](../architecture/README.md)
