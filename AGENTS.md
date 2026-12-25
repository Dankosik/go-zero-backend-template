# Go Backend Platform Template

This repository is a personal backend factory of production Go bricks so an AI agent can assemble a frontend-ready backend—single service or multi-service—overnight while focusing strictly on business logic.

## Product principles

* **Deep standard bricks (pit of success):** Package every repeatable technical pipeline once as an opinionated, fail-closed platform brick so services never hand-assemble infrastructure or drift. Keep every brick's public boundary strictly on standard Go types (HTTP handlers and multiplexers, structured logging, contexts, native database transactions, gRPC servers).
* **Selection order:** Go stdlib, then mature libraries and official SDKs (including thin adapters for common SaaS such as email or payments), then thin platform glue only for concrete production invariants missing out of the box.
* **High rigor without absurdity:** Protect commercial invariants (atomic transactions, idempotency, redacted diagnostics, bounded waits, graceful shutdown) without multi-hundred-line workarounds around standard libraries. When a local constraint forces heavy glue or banning a stdlib package, challenge the constraint first.
* **Overnight-agent test:** Build reusable bricks proactively for future products, keeping only what saves an agent from rewriting technical plumbing or missing a real failure mode. If a brick requires scattering proprietary calls inside business handlers or mirroring a library's full API, move the behavior to an automatic boundary or delete it.
* **Full-platform copy, binary-level modularity:** Adopting products copy the full platform and wire only what each executable needs ([ADR 003](docs/decisions/003-distribution.md)); unused packages require no infrastructure or credentials. Delete obsolete paths completely—the template carries no compatibility promise.

## Where to read next

* Building a new product backend → [Building a service](docs/building-a-service.md) (primary guide alongside the platform packages; examples verify the platform).
* Choosing or replacing a library or brick → [ADR 001](docs/decisions/001-stdlib-foundation.md) and [Technology stack](docs/technology.md).
* Changing platform packages, boundaries, or tests → [Contributing](docs/development/contributing.md).

## Engineering skills

Before writing or editing Go or Go tests, all agents and subagents must read and apply `production-go:go-coder`, `production-go:go-testing`, and their applicable references and skills.

## Repository rules

* Keep only lasting rules here. Write repository materials in English; distinguish verified results from plans in the user's language.
* Keep documentation strictly high-level and durable: record decisions, boundaries, invariants, and trade-offs. Do not link to code files, mirror implementation details, or list versions, symbols, or test inventories that live in code and manifests.
* Keep `main` read-only during development. Isolate each writer, follow the [branch workflow](docs/development/contributing.md#branches-and-parallel-agents), and publish or merge only when authorized.
* Use the smallest test exposing a failure, honor all automated repository gates, and before claiming readiness state what the next service reuses, still implements, and why.
