# ADR 001 — Go stdlib foundation and deep standard bricks

## Decision

Build the service foundation on Go standard library primitives, mature specialist libraries, and thin official SDK adapters—packaged as deep, opinionated platform bricks whose public boundaries remain strictly standard Go types:

* **Selection order:** Use Go stdlib first (HTTP serving and routing, structured logging, cooperative signal cancellation, strict JSON), then mature specialist libraries and official SDKs (gRPC, PostgreSQL, durable jobs, JetStream, Redis, official OpenTelemetry instrumentation, OpenAPI and Protobuf code generators, common SaaS SDKs), and add platform glue only for concrete production invariants missing out of the box.
* **Deep technical bricks (pit of success):** Assemble each error-prone technical pipeline once inside the platform (TLS, timeouts, admission limits, outer liveness/readiness probes, fail-closed auth wiring, standard OpenTelemetry instrumentation, secret redaction, graceful drain, database commit classification, durable delivery) so every service gets the same proven behavior without hand-wiring infrastructure.
* **Standard Go seams:** Keep every brick's public contract on ordinary Go types—HTTP handlers and multiplexers, standard middleware signatures, structured loggers, contexts, native database pools and transactions, and native gRPC servers—so business handlers contain only domain logic and standard tools plug in without adapters.
* **Standard contract generation:** Use OpenAPI-first generation for external HTTP contracts and Protobuf generation for unary RPCs and versioned events, owning all application assembly and business logic directly ([ADR 003](003-distribution.md), [ADR 004](004-contracts.md)).

## Rejected alternatives

Three extremes were explicitly evaluated and rejected:

* **Umbrella web/microservice framework (previous `go-zero` foundation and similar frameworks):** Framework defaults for routing, middleware, logging, global process signal hooks, configuration loading, and RPC clashed with commercial reliability and security invariants. Maintaining workarounds around disabled framework defaults cost more code, dependencies, and cognitive friction for agents than the boilerplate the framework removed, while creating conflicting conventions with native Go libraries.
* **Custom internal framework:** Hiding standard Go libraries behind proprietary routers, full-API wrappers, or mandatory per-handler observability hooks forces agents to learn a local dialect, invites omissions in business handlers, and increases maintenance cost with every library upgrade.
* **Loose low-level helpers without reference assembly:** Expecting each service to manually compose middleware order, auth readiness checks, transport timeouts, and shutdown sequences creates drift across services and makes subtle production mistakes easy to introduce.

## Trade-offs and reversal triggers

* Accepting off-the-shelf library idioms (exact-case YAML, standard OpenTelemetry semantic conventions, OpenAPI tooling defaults) trades bespoke formatting for vastly lower glue code and immediate familiarity for both humans and AI agents.
* **Revisit the constraint before writing a workaround:** Whenever enforcing a local template rule would require non-trivial reflection, forked adapters, or banning a Go stdlib package, challenge the local rule first before adding platform glue.
* Revisit an individual specialist library when its failure semantics, maintenance posture, or licensing no longer fit the platform's commercial invariants.

[Building a service](../building-a-service.md) · [Runtime defaults](012-runtime.md) · [Technology stack](../technology.md)
