# Building a service

[Product vision](vision.md) · [Architecture](architecture/README.md) · [Pattern studies](patterns/README.md) · [Technology stack](technology.md) · [Decisions](decisions/README.md)

This guide is the primary assembly path for an AI agent building a new product backend from this repository. The authoritative specification for each brick lives here and in the platform packages themselves; the repository examples exist to verify the platform rather than serve as copy-paste catalogues.

**Start at Layer 2, drop to Layer 1 only when needed:** Use the platform's thin assembly chassis (process runners, idempotency orchestrators, outbox/inbox runners, migrator entrypoints) as the default path for standard APIs and workers so startup, shutdown, auth, telemetry, and retry safety cannot drift. Drop directly to independent Layer 1 bricks only when a service or endpoint genuinely diverges (for example, a stateless HTTP service without a database, domain-keyed uniqueness instead of separate receipts, or a custom transport flow).

## 1. Start from one shared platform copy per product

Copy the full platform library, parameterized container build, and deployment/observability templates **once** into the root of the new product repository and set the product's own Go module path ([ADR 003](decisions/003-distribution.md)). Never duplicate platform code inside individual microservices.

Each executable inside the product repository imports only the platform packages it actually needs. Because Go links only imported packages into each binary, a narrow service (such as a worker writing parsed files to PostgreSQL) carries zero bytes, runtime dependencies, migration requirements, or credentials from unused bricks like HTTP, gRPC, caching, or messaging. Unused platform packages can remain on the shelf for future services or be deleted cleanly when the product does not need them.

## 2. Select capabilities by topology

Both single-service and multi-service products are first-class from day one:

| Product need | Platform bricks and tools to wire |
| --- | --- |
| External HTTP API | OpenAPI contract + standard HTTP server bindings, hardened HTTP server brick, strict JSON decode and RFC 9457 problem responses, structured logging, optional OTLP telemetry |
| Relational state and safe retries | PostgreSQL pool and error classification, out-of-band SQL migrations, request idempotency receipts |
| Single-service background work | Transactional durable jobs enqueued on the same PostgreSQL transaction as business state |
| Multi-service synchronous calls | Protobuf contracts, mTLS unary gRPC server and deadline-budgeted peer client, explicit user token exchange where acting on a user's behalf |
| Multi-service durable events | Transactional outbox relay, JetStream broker streams, transactional inbox consumer with deduplication |
| End-user sign-in | OIDC/OAuth2 Bearer verification for APIs and browser OIDC sessions for web apps, wired through the server's fail-closed auth boundary |
| Optional display cache | Valkey direct client for small, public, delay-tolerant reads outside authorization and write correctness |
| Common external SaaS (email, payments) | Thin provider adapters over official SDKs or standard protocols with explicit delivery and reconciliation rules |

## 3. Assemble each executable in four steps

1. **Define wire contracts first:** Write OpenAPI schemas for external HTTP routes (for both frontend client generation and server bindings) and Protobuf schemas for inter-service RPCs and versioned events ([ADR 004](decisions/004-contracts.md)). Generate wire bindings with standard tooling and never hand-edit generated output.
2. **Define storage and privileges:** Write service-local SQL schemas, expand-first migrations, and least-privilege role grants (`app`, `worker`, `migrate`) ([ADR 011](decisions/011-postgres.md)).
3. **Wire the process entrypoint in shutdown order:** Load and validate strict exact-case YAML configuration, initialize redacted structured logging, derive a cooperative signal-cancellation context, and open resources so LIFO `defer` cleanup naturally enforces ordered shutdown ([ADR 012](decisions/012-runtime.md)):
   * Open storage pools first (closed last).
   * Start telemetry next (flushed after traffic drains and before pools close).
   * Open outbound peer clients and auth trust sources next (released immediately after serving stops).
   * Mount generated routes on a standard HTTP multiplexer (or register gRPC services on a standard gRPC server), pass them into the hardened server brick with fail-closed auth and readiness checks, and block on cooperative serving until cancellation.
4. **Keep business handlers strictly about business logic:** Inside each handler, check resource permissions, decode the body strictly after authentication, run atomic database transactions (never holding transactions open across remote calls), and map domain outcomes to uniform RFC 9457 problems or explicit unknown-outcome responses. Do not scatter manual telemetry, audit, or shutdown hooks through handlers—those belong to automatic middleware and platform bricks. Size explicit admission limits, worker concurrency, and connection pools from each service's bottleneck resource (database connection budget, external provider rate limits, per-operation peak memory, or CPU budget) rather than host CPU counts, and never put secrets or personal data into goroutine labels or panic payloads.

## 4. Morning handoff checklist

Before declaring a backend ready for frontend integration and deployment ([ADR 007](decisions/007-release.md)), deliver:

* Valid, up-to-date OpenAPI (and Protobuf) contracts verified against regenerated bindings.
* Service-local SQL migrations, least-privilege role grants, and runnable configuration templates.
* Working liveness and readiness probes, redacted structured logs, and standard OpenTelemetry metrics matching the portable alert rules.
* Falsifiable unit and integration tests exercising real transport, storage, and failure paths (including unknown commit outcomes and graceful shutdown).
* Parameterized non-root container build inputs and operator recovery guidance for irreversible side effects.
