# nilshift

nilshift is a Go backend framework for developers and coding agents. Products own a copy of the source. Design each addition so the next service can start with a user-facing feature and reuse the infrastructure for one service or many.

## Product principles

* **Two-layer platform (standard bricks + thin assembly chassis):**
  * **Layer 1 — Independent standard bricks:** Package each technical capability (HTTP/gRPC serving, auth, database pools, durable jobs, messaging, caching, outbound/SaaS adapters) as an opinionated, fail-closed brick over Go stdlib and mature libraries, decoupled from other bricks so unused capabilities link zero bytes and require no infrastructure or credentials.
  * **Layer 2 — Thin assembly chassis (micro-framework):** Compose Layer 1 bricks into ready-made process lifecycles and workflow orchestrators (API/worker/migrator runners, receipt-based idempotency, transactional outbox/inbox runners, route policy guards) so services never hand-assemble infrastructure or drift.
* **Three guardrails for the chassis:** Keep the micro-framework thin and transparent by never building custom engines (no custom routers, ORMs, DI containers, loggers, or protocol parsers), keeping every business-facing seam strictly on standard Go types (HTTP handlers and multiplexers, structured logging, contexts, native database transactions, gRPC servers, standard HTTP clients), and preserving a direct escape hatch to Layer 1 whenever a service or endpoint has non-standard semantics.
* **Default assembly rule:** When building a new product, start at Layer 2 and drop to Layer 1 only when business semantics genuinely diverge. When evolving nilshift, move repeatable multi-brick glue into Layer 2 whenever it passes all three guardrails.
* **Selection order:** Go stdlib, then mature libraries and official SDKs (including thin adapters for common SaaS such as email, storage, or payments), then thin platform glue only for concrete production invariants missing out of the box.
* **High rigor without absurdity:** Protect commercial invariants (atomic transactions, idempotency, redacted diagnostics, bounded waits, graceful shutdown) without multi-hundred-line workarounds around standard libraries. When a local constraint forces heavy glue or banning a stdlib package, challenge the constraint first.
* **Overnight-agent test:** Build reusable bricks and chassis helpers proactively for future products, keeping only what saves an agent from rewriting technical plumbing or missing a real failure mode. If a helper requires scattering proprietary calls inside business handlers or mirroring a library's full API, move the behavior to an automatic boundary or delete it.
* **Full-platform copy, binary-level modularity:** Adopting products copy the full platform once and wire only what each executable needs ([ADR 003](docs/decisions/003-distribution.md)); Layer 1 never depends on Layer 2. Delete obsolete paths completely. nilshift makes no backward-compatibility promise to independent copies.

## Where to read next

* Building a new product backend → [Building a service](docs/building-a-service.md) (primary guide alongside the platform packages; examples verify the platform).
* Choosing or replacing a library or brick → [ADR 001](docs/decisions/001-stdlib-foundation.md) and [Technology stack](docs/technology.md).
* Changing platform packages, boundaries, or tests → [Contributing](docs/development/contributing.md).

## Engineering skills

Before writing or editing Go or Go tests, all agents and subagents must read and apply `production-go:go-coder`, `production-go:go-testing`, and their applicable references and skills.

## Repository rules

* Keep only lasting rules here. Write repository materials in English; distinguish verified results from plans in the user's language.
* Express invariants through clear names, types, and falsifiable tests, and rationale in `docs/`; keep handwritten source and tests free of comments except required tool directives.
* Keep documentation strictly high-level and durable: record decisions, boundaries, invariants, and trade-offs. Do not link to code files, mirror implementation details, or list versions, symbols, or test inventories that live in code and manifests.
* Keep `main` read-only during development. Isolate each writer, follow the [branch workflow](docs/development/contributing.md#branches-and-parallel-agents), and publish or merge only when authorized.
* Use the smallest test exposing a failure, honor all automated repository gates, and before claiming readiness state what the next service reuses, still implements, and why.
* When reviewing test strength, follow [Mutation review](docs/development/contributing.md#mutation-review). Reproduce survivors at the owning boundary before changing tests. Never optimize for a mutation percentage.
