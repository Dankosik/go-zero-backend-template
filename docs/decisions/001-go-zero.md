# ADR 001 — Prefer go-zero when it reduces work

## Decision

Use go-zero as the preferred foundation for Go services. Start with the native APIs of Go, go-zero and the libraries that own each protocol. Select the simplest option that meets the actual behavior a caller needs. Keep one recommended implementation for a given need.

* For HTTP and RPC, consider the framework’s conventions, configuration and supported extension points first. Use a standard or specialist library when it satisfies the contract more directly.
* Share a Go package for repeated work such as configuring logs, connection pools or telemetry. Keep the underlying types accessible. A helper can return a pgx pool and let the application pass its transaction directly.
* Centralize coordination that belongs to a technical pattern, such as durable publication after a database write. Leave the decision to publish and the contents of the event to the product.
* Use standard generation for contract-derived code. Follow [source ownership](003-distribution.md) for the rest of the application.

## Trade-offs

A wrapper that repeats a library’s API makes upgrades and diagnosis harder. A shared implementation earns its place when it removes repeated technical decisions or prevents a concrete failure. A second implementation needs a distinct use case.

Compare alternatives across the same request, including failure handling, deployment inputs and operating cost. Retain the smallest test that exposes the relevant difference. Review a framework choice when maintaining overrides costs more than the work it saves.

[Framework](https://github.com/zeromicro/go-zero) · [Current runtime decisions](foundation.md) · [Ownership](../architecture/README.md)
