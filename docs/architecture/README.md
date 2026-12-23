# Architecture and ownership

[Project overview](../../README.md) · [Technology decision register](../technology.md) · [Decisions](../decisions/README.md) · [Delivery plan](../roadmap.md)

An agent assembles the backend with ordinary Go code and [product-owned source](../decisions/003-distribution.md). A monolith calls local packages directly. When a product needs separate services, each owns its data and exposes an explicit contract. The same technical implementation can serve both arrangements.

## Implemented local path

[Invitations](../../examples/invitations/internal/app/server.go) and Standalone share the HTTP router, admission rules, header bounds and drain. Invitations serves HTTPS, verifies a Bearer access token against configured issuer trust and checks current database rights. Standalone needs no store. See the [runtime decision](../decisions/foundation.md#protected-transports) and [operating contract](../operations/README.md#protected-service-runtime).

For durable delivery, follow the [Messaging guide](messaging/README.md) and [acceptance boundaries](messaging/ownership.md). Check the [qualification evidence](messaging/qualification.md) before relying on a particular guarantee.

The [standalone API](../../examples/standalone/cmd/standalone/main.go) requires only its own YAML configuration. [Quotes](../../examples/rpc/quotes/cmd/quotes/main.go) and [Rates](../../examples/rpc/rates/cmd/rates/main.go) run as different processes. Quotes exposes go-zero REST routes. Rates registers its generated unary service on the [gRPC server](../../internal/platform/peer/server.go). Selecting a peer adds a typed client. Each API owns the [readiness checks](../decisions/foundation.md#signals-and-recovery) for the operations it serves.

1. The [Quote handler](../../examples/rpc/quotes/internal/handler/quotehandler.go) accepts strict JSON, verifies presence and translates public errors. It assembles the operation with a single lookup function.
2. The [use case](../../examples/rpc/quotes/internal/logic/quotelogic.go) checks the source, tier and amount before deciding whether to call out. The free path stays local. Fee arithmetic and rounding are independent of HTTP and RPC.
3. The [Rates adapter](../../examples/rpc/quotes/internal/clients/rates.go) calls the shared stub and verifies presence and tier identity. Quotes bounds the rate before multiplication. [Rates logic](../../examples/rpc/rates/internal/logic/getratelogic.go) owns the price table.
4. [ServiceContext](../../examples/rpc/quotes/internal/svc/servicecontext.go) owns one client connection. REST returns from drain before that connection closes. No service imports another service.

[Runtime decisions](../decisions/foundation.md) cover each adjustment to native defaults. [Generation](../../dev/README.md) maps goctl output to these paths. The [Orders and Audit examples](../../examples/messaging) use explicit worker commands with their own configuration and database login. Integration tests add synthetic data and effect probes.

## Four responsibilities

The [data profile](../decisions/011-postgres.md) adds an optional connection constructor and a separately built tool. The [Notes example](../../examples/notes) shows the process wiring and SQL. The process owns the pool and shutdown. Include [authorization waits](adoption/postgres.md) when sizing the write budget. A transaction participant receives the active transaction and cannot select a different connection.

| Layer | Owns | Delegates |
| --- | --- | --- |
| Business services | Use cases, data, transaction boundaries, permissions, public contracts, freshness and the meaning of events | Scheduling, connections, transport plumbing and routine diagnostics |
| Reusable patterns | Coordination across technologies, including atomic enqueue, replay, deduplication and recovery | Domain decisions and underlying protocols |
| Technology foundation | go-zero and goctl for service conventions, specialist clients for storage and delivery | Product policy and deployment credentials |
| Backend delivery | Contract generation, tool versions, tests, builds, configuration requirements and diagnostic definitions | Provisioning, deployment, backups and operation of infrastructure |

For example, the service passes a native pgx transaction to the Outbox when an event is required. The product decides which state transition creates the event. The shared package records the obligation. A worker handles delivery and retries. The [infrastructure owner](../decisions/007-release.md) operates the database and broker.

## Choose the simplest suitable API

| Responsibility | First choice | Template responsibility |
| --- | --- | --- |
| HTTP | go-zero REST and goctl API generation | Define the public error contract, authorization order, body limits and strict input policy per operation. |
| [RPC service client design](service-clients/README.md) | grpc-go and generated service bindings | Own Protobuf compatibility, deadlines, peer identity, message bounds and response checks. |
| Configuration and assembly | conf, typed config and ServiceContext | Validate cross-field constraints. Construct only selected resources. Use explicit constructors. |
| Logging and telemetry | logx and unsampled native correlation locally, [OTLP](../decisions/006-observability.md) when export is selected | Select one exporter path per signal, redact sensitive fields and prevent duplicate spans or counters. |
| Discovery and balancing | go-zero clients with explicit targets or a configured discovery backend | Use simple local addresses by default. Keep a registry optional. |
| Resilience | go-zero middleware, breaker, rate limits and load shedding | [Scope failure history to the calls it predicts](../patterns/research/circuit-breaker.md#which-calls-should-share-history). [Reserve capacity at shared bottlenecks](../patterns/research/bulkhead.md#where-to-reserve-capacity). Keep saved replays independent of an unavailable downstream. |
| [Lifecycle](../patterns/research/graceful-shutdown.md#who-accepts-finishes-and-reclaims-work) | Framework startup and shutdown facilities | Register resources once. Coordinate the worker, broker, exporter and database shutdown order. |

Prefer go-zero where it reduces total work. A common package is appropriate for repeated setup or a real technical gap. Keep native APIs available to callers. See [ADR 001](../decisions/001-go-zero.md).

## Repository map

[Examples](../../examples/README.md) own application contracts, generated bindings, command entry points, SQL and business policy. They share technical mechanisms through [internal/platform](../../internal/platform/README.md). Platform packages can import one another and must stay independent of applications and test harnesses. Keep synthetic identities and fault controls in [tests](../../tests/README.md) and example integration harnesses. Use the [development tools](../../dev/README.md) for contract generation and checks.

[ADR 003](../decisions/003-distribution.md) covers the source a product owns. [ADR 009](../decisions/009-repository.md) covers what each command builds. This checkout uses one runtime module. Across service boundaries, keep storage private, communicate through contracts and release each service independently.

For example, the API can enqueue a job and the worker can execute it. Both use the product's copy of [Jobs](../../internal/platform/jobs/README.md). Keeping the enqueue operation in its [own package](../../internal/platform/jobs/enqueue/) lets the API use the caller's transaction without starting a worker or loading provider credentials.

## Service layout

Include only the parts that have a caller.

| Path | Role |
| --- | --- |
| `cmd`, `etc`, `config` | Select a process, load settings, validate prerequisites and start the framework. Configuration examples contain no real credentials. |
| `svc` | Compose ServiceContext and inject the dependencies each operation actually needs. Keep infrastructure clients at the edge. |
| `handler`, `types` | Translate the wire format, authenticate, validate request shape and return public errors. |
| `logic` | Coordinate a use case, including authorization for the action, transaction scope and dependency failure policy. |
| `domain` | Extract invariants when they have independent meaning or multiple entry points. Simple operations can stay in logic. |
| `repository`, `migrations` | Persist owned state and enforce database constraints. Keep transaction-bound writes on one handle. |
| `clients` | Convert peer responses into local values and check that each reply belongs to the request. |
| `consumer` | Decode an event and call the same business rules through the Inbox boundary. |

Avoid passing an entire ServiceContext into domain code. A service may use go-zero directly in its adapters. Keep [contract-derived files](../../dev/README.md#file-ownership) separate from the application code that an agent edits.

## Complete means usable

A capability ships with its configuration, dependency rules, ownership, examples, migration and access needs, telemetry, tests, shutdown behavior and recovery instructions. Removing it must remove its startup requirements. Every guarantee names the component that repairs a failure. No cloud provider, Kubernetes cluster or particular production topology is mandatory.
