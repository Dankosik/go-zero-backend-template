# Go Backend Platform Template

A Go backend factory combining independent standard production bricks with a thin, opinionated assembly chassis built strictly on Go stdlib and mature libraries. Products copy the full platform source once and own it directly—wiring only the capabilities each executable needs across a single service or independent services without umbrella frameworks, custom engines, or template release coupling.

## Core principles

* **Two-layer platform (standard bricks + thin assembly chassis):** Package each technical capability once as an independent, fail-closed Layer 1 brick, and compose common process lifecycles and reliable workflows into a thin Layer 2 micro-framework—keeping every business-facing seam on standard Go types with a direct escape hatch to Layer 1.
* **Stdlib and mature libraries first:** Build on Go stdlib, standard contract generators (OpenAPI and Protobuf), official OpenTelemetry instrumentation, and official SDKs for common external providers; never build custom routers, ORMs, DI containers, or protocol engines.
* **High rigor without absurdity:** Bound waits and concurrency, serialize concurrent writes, survive restarts, classify uncertain commits explicitly, and redact secrets at the source—revisiting local constraints whenever enforcing them requires heavy workarounds around standard libraries.
* **Source ownership:** Adopting products copy the platform library once and wire packages through ordinary Go imports; no umbrella framework, hidden code magic, or compatibility burden on the template.

## Repository layout

Code, contracts, manifests, and tests are the single source of truth for implementation details and pinned versions:

* `internal/platform` — portable, modular Go platform bricks with standalone tests.
* `examples` — compact verification services proving platform contracts, wiring, migrations, and integration paths.
* `deploy` — provisioning templates, broker profiles, diagnostic SQL views, and portable observability definitions.
* `build` — parameterized multi-stage non-root container build.
* `tests` — cross-service contract, authentication, resilience, adoption, and end-to-end suites.
* `docs` — product vision, service assembly playbook, architectural decisions, operating boundaries, and distributed-systems pattern studies.

## Local verification

Standard Go commands build and test committed source directly; repository checks run through `just` (`just check` without Docker, `just test-integration` with disposable local containers).

## Documentation

* [Building a service](docs/building-a-service.md)
* [Product vision](docs/vision.md)
* [Architecture and ownership](docs/architecture/README.md)
* [Messaging and durable delivery](docs/architecture/messaging.md)
* [Technology stack](docs/technology.md)
* [Architecture decision records](docs/decisions/README.md)
* [Distributed pattern studies](docs/patterns/README.md)
* [Operations and recovery](docs/operations/README.md)
* [Contributing and testing principles](docs/development/contributing.md)
* [Security boundaries](SECURITY.md)
