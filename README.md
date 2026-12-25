# Go Zero Backend Template

A modular Go backend template built around go-zero. Products copy the source they need and own it directly—keeping tested transport, storage, identity, durable delivery, and shutdown mechanics across a monolith or independent services without template SDK or release coupling.

## Core principles

* **Source ownership:** Adopt the full platform library or selected packages via ordinary Go imports; no central runtime SDK, custom project generator, or template updater.
* **Native APIs first:** Prefer Go stdlib, go-zero conventions, and mature protocol libraries; share setup and reliability mechanics without hiding native types or business rules.
* **Explicit boundaries:** Separate business rules from infrastructure plumbing, request serving from schema migrations, and backend handoff from environment operations.
* **Commercial reliability:** Bound waits and concurrency, serialize concurrent writes, survive restarts, classify uncertain outcomes explicitly, and make stalled work recoverable.

## Repository layout

Code, contracts, manifests, and tests are the single source of truth for implementation details and pinned versions:

* `internal/platform` — portable, modular Go packages with standalone tests.
* `examples` — reference services showing real callers, wire contracts, SQL migrations, and integration tests.
* `deploy` — provisioning templates, broker profiles, diagnostic SQL views, and observability artifacts.
* `build` — parameterized multi-stage non-root container build.
* `tests` — cross-service contract, authentication, resilience, adoption, and end-to-end suites.
* `docs` — high-level product vision, architectural decisions, operating boundaries, and distributed-systems pattern notes.

## Local verification

Standard Go commands build and test committed source directly; repository checks run through `just` (`just check` without Docker, `just test-integration` with disposable local containers).

## Documentation

* [Product vision](docs/vision.md)
* [Architecture and ownership](docs/architecture/README.md)
* [Messaging and durable delivery](docs/architecture/messaging.md)
* [Technology stack](docs/technology.md)
* [Architecture decision records](docs/decisions/README.md)
* [Distributed pattern studies](docs/patterns/README.md)
* [Operations and recovery](docs/operations/README.md)
* [Contributing and testing principles](docs/development/contributing.md)
* [Security boundaries](SECURITY.md)
