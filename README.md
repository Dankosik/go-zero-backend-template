# Go Backend Platform Template

A Go backend factory built from deep, standard production bricks. Products copy the full platform source and own it directly—wiring only the capabilities each executable needs across a single service or independent services without a web framework, central SDK, or template release coupling.

## Core principles

* **Deep standard bricks:** Package repeatable technical pipelines (hardened HTTP and gRPC serving, auth wiring, database pools, durable jobs, messaging, observability, redaction) once inside the platform while keeping every public seam on standard Go types so business code stays plain Go.
* **Stdlib and mature libraries first:** Build on Go stdlib, standard contract generators (OpenAPI and Protobuf), official OpenTelemetry instrumentation, and official SDKs for common external providers; add thin platform glue only for concrete production invariants.
* **High rigor without absurdity:** Bound waits and concurrency, serialize concurrent writes, survive restarts, classify uncertain commits explicitly, and redact secrets at the source—revisiting local constraints whenever enforcing them requires heavy workarounds around standard libraries.
* **Source ownership:** Adopting products copy the platform library once and wire packages through ordinary Go imports; no custom project generator, umbrella framework, or compatibility burden on the template.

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
