# ADR 001 — Go stdlib foundation, standard bricks, and thin assembly chassis

## Decision

Build the service foundation on Go standard library primitives, mature specialist libraries, and thin official SDK adapters—organized into two clear layers whose business-facing seams remain strictly standard Go types:

* **Selection order:** Use Go stdlib first (HTTP serving and routing, structured logging, cooperative signal cancellation, strict JSON), then mature specialist libraries and official SDKs (gRPC, PostgreSQL, durable jobs, JetStream, Redis, official OpenTelemetry instrumentation, OpenAPI and Protobuf code generators, common SaaS SDKs), and add platform glue only for concrete production invariants missing out of the box.
* **Layer 1 — Independent standard bricks:** Encapsulate each error-prone technical capability once inside a standalone, fail-closed brick (TLS, timeouts, admission limits, outer liveness/readiness probes, fail-closed auth wiring, standard OpenTelemetry instrumentation, secret redaction, graceful drain, database commit classification, durable delivery, external SaaS adapters). Layer 1 bricks stay independent so each binary pays only for what it imports.
* **Layer 2 — Thin assembly chassis (micro-framework):** Compose Layer 1 bricks into opinionated process runners and workflow orchestrators (API, worker, relay, subscriber, and migrator lifecycles; receipt-based idempotency; route policy and typed handler helpers) so new services get proven wiring out of the box without reassembling infrastructure or drifting across executables.
* **Standard Go seams and escape hatches:** Keep every Layer 1 and Layer 2 business boundary on ordinary Go types—HTTP handlers and multiplexers, standard middleware signatures, structured loggers, contexts, native database pools and transactions, standard HTTP clients, and native gRPC servers. Any service or route with divergent semantics may bypass Layer 2 and call Layer 1 directly.
* **Standard contract generation:** Use OpenAPI-first generation for external HTTP contracts and Protobuf generation for unary RPCs and versioned events, owning all application assembly and business logic directly ([ADR 003](003-distribution.md), [ADR 004](004-contracts.md)).

## Rejected alternatives

Three extremes were explicitly evaluated and rejected:

* **Umbrella web/microservice framework (previous `go-zero` foundation and similar frameworks):** Framework defaults for routing, middleware, logging, global process signal hooks, configuration loading, and RPC clashed with commercial reliability and security invariants. Maintaining workarounds around disabled framework defaults cost more code, dependencies, and cognitive friction for agents than the boilerplate the framework removed, while creating conflicting conventions with native Go libraries.
* **Proprietary Go dialect and custom engines:** Hiding standard Go libraries behind custom routers, ORMs, DI containers, full-API wrappers, or mandatory per-handler observability hooks forces agents to learn a local dialect, invites omissions in business handlers, and increases maintenance cost with every library upgrade. By contrast, a thin assembly chassis that composes standard libraries while preserving standard Go types and escape hatches is explicitly encouraged.
* **Loose low-level helpers without reference assembly:** Expecting each service to manually compose middleware order, auth readiness checks, transport timeouts, idempotency state machines, and shutdown sequences creates drift across services and makes subtle production mistakes easy to introduce.

## Trade-offs and reversal triggers

* Accepting off-the-shelf library idioms (exact-case YAML, standard OpenTelemetry semantic conventions, OpenAPI tooling defaults) trades bespoke formatting for vastly lower glue code and immediate familiarity for both humans and AI agents.
* **Revisit the constraint before writing a workaround:** Whenever enforcing a local template rule would require non-trivial reflection, forked adapters, or banning a Go stdlib package, challenge the local rule first before adding platform glue.
* Revisit an individual specialist library when its failure semantics, maintenance posture, or licensing no longer fit the platform's commercial invariants.

[Building a service](../building-a-service.md) · [Runtime defaults](012-runtime.md) · [Technology stack](../technology.md)
