# Shared business rules

[Architecture](../../docs/architecture/README.md)

A rule belongs here only if the consuming services agree that it must change for all of them at the same time. A product identifier grammar shared by Catalog and Orders is a possible example. A coincidentally similar buyer identifier is a separate rule.

Each package needs a bounded purpose, named consumers and compatibility tests for accepted and rejected values. Keep it independent of go-zero, repositories, generated transports, telemetry and service internals. Do not share entire entities, database rows or a generic utilities package. If consumers diverge, move the rule back into their services and preserve wire compatibility during the transition.
