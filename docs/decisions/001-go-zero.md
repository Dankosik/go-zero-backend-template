# ADR 001 — Prefer go-zero when it reduces work

## Decision

Prefer [go-zero](https://github.com/zeromicro/go-zero) as the Go service foundation, starting from native Go, framework, and protocol-library APIs. Choose the simplest option meeting caller behavior and keep one default per need:

* **HTTP and RPC:** Check go-zero conventions, config, and extension points first; use stdlib or a specialist library when it fits more directly.
* **Shared packages:** Share repeated setup (logging, pools, telemetry) without hiding native types (e.g., return a pgx pool so callers pass transactions directly).
* **Coordination:** Centralize technical patterns like post-write publication; leave publish decisions and payloads to the product.
* **Generation:** Use standard generators for contracts and [source ownership](003-distribution.md) for everything else.

## Trade-offs

* Wrappers mirroring a library's API hinder upgrades and diagnosis. Shared code earns its place by removing repeated technical decisions or preventing concrete failures; a second implementation needs a distinct use case.
* Compare alternatives on the same request (failure handling, deployment inputs, operating cost) with the smallest exposing test; revisit the framework when maintaining overrides costs more than the work it saves.

[Current runtime decisions](foundation.md) · [Ownership](../architecture/README.md)
