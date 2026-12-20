# Architecture and ownership

[Project overview](../../README.md) · [Technology decision register](../technology.md) · [Decisions](../decisions/README.md) · [Delivery plan](../roadmap.md)

The product is the path from an empty repository to a maintained backend. A reference service demonstrates that path and gives maintainers a way to break it deliberately in tests.

## Implemented local path

For Stage 4, follow the [Messaging guide](messaging/README.md) and [acceptance boundaries](messaging/ownership.md). Keep [qualification evidence](messaging/qualification.md) separate from the design.

The [standalone API](../../services/standalone/cmd/standalone/main.go) requires only its own YAML configuration. [Quotes](../../services/quotes/cmd/quotes/main.go) and [Rates](../../services/rates/cmd/rates/main.go) run as different processes. Both API commands mount generated routes on go-zero REST. Rates registers the generated unary server on zrpc. Selecting a peer adds a typed client. Each API owns the [readiness checks](../decisions/foundation.md#signals-and-recovery) for the operations it serves.

1. The [Quote handler](../../services/quotes/internal/handler/quotehandler.go) accepts strict JSON, verifies presence and translates public errors. It assembles the operation with a single lookup function.
2. The [use case](../../services/quotes/internal/logic/quotelogic.go) checks the source, tier and amount before deciding whether to call out. The free path stays local. Fee arithmetic and rounding are independent of HTTP and RPC.
3. The [Rates adapter](../../services/quotes/internal/clients/rates.go) calls the shared stub and verifies presence and tier identity. Quotes bounds the rate before multiplication. [Rates logic](../../services/rates/internal/logic/getratelogic.go) owns the price table.
4. [ServiceContext](../../services/quotes/internal/svc/servicecontext.go) owns one client connection. REST returns from drain before that connection closes. No service imports another service.

[Runtime decisions](../decisions/foundation.md) cover each adjustment to native defaults. [Generation](../../dev/README.md) maps goctl output to these paths. A worker defaults to a disposable tick loop. A selected durable worker has its own configuration, database login and owner-defined effect probe. The shop remains a disposable adoption fixture.

## Four responsibilities

The [data profile](../decisions/011-postgres.md) adds an optional connection constructor and a separately built tool. The [temporary service](../../tests/adoption/testdata/notes) demonstrates the editable wiring. A concrete adapter owns the service SQL. ServiceContext owns shutdown. Keep pool access out of transaction participants and do not import logic from the adapter. Generated logic already depends on the service context.

| Layer | Owns | Delegates |
| --- | --- | --- |
| Business services | Use cases, data, transaction boundaries, permissions, public contracts, freshness and the meaning of events | Scheduling, connections, transport plumbing and routine diagnostics |
| Reusable patterns | Coordination across technologies, including atomic enqueue, replay, deduplication and recovery | Domain decisions and underlying protocols |
| Technology foundation | go-zero and goctl for service conventions, specialist clients for storage and delivery | Product policy and deployment credentials |
| Repository infrastructure | Generation, tool versions, local environments, tests, builds, release checks, documentation and upgrades | Runtime domain decisions |

A request enters a go-zero handler, reaches a use case and calls service-owned ports. Adapters implement the ports with configured dependencies. The repository generator assembles this graph ahead of time. The application uses ordinary Go calls.

## Use go-zero first

| Responsibility | First choice | Template responsibility |
| --- | --- | --- |
| HTTP | go-zero REST and goctl API generation | Define the public error contract, authorization order, body limits and strict input policy per operation. |
| RPC | zrpc and goctl RPC scaffolding | Own Protobuf compatibility, deadlines, peer identity, message bounds and response checks. |
| Configuration and assembly | conf, typed config and ServiceContext | Validate cross-field constraints. Construct only selected resources. Use explicit constructors. |
| Logging and telemetry | logx and unsampled native correlation locally, [OTLP](../decisions/006-observability.md) when export is selected | Select one exporter path per signal, redact sensitive fields and prevent duplicate spans or counters. |
| Discovery and balancing | go-zero clients with explicit targets or a configured discovery backend | Use simple local addresses by default. Keep a registry optional. |
| Resilience | go-zero middleware, breaker, rate limits and load shedding | [Scope failure history to the calls it predicts](../patterns/research/circuit-breaker.md#which-calls-should-share-history). [Reserve capacity at shared bottlenecks](../patterns/research/bulkhead.md#where-to-reserve-capacity). Keep saved replays independent of an unavailable downstream. |
| [Lifecycle](../patterns/research/graceful-shutdown.md#who-accepts-finishes-and-reclaims-work) | Framework startup and shutdown facilities | Register resources once. Coordinate the worker, broker, exporter and database shutdown order. |

Use documented options and extension points first. A custom adapter needs a caller, a concrete missing guarantee and a test. Avoid a second HTTP router, configuration language, RPC stack, logger, DI container or scheduler. See [ADR 001](../decisions/001-go-zero.md).

## Repository map

| Path | Owner and rule |
| --- | --- |
| [api/](../../api/README.md) | Service-owned HTTP, Protobuf and event contracts. Each contract has one editable source. |
| [services/](../../services/README.md) | Independent deployables. Each service owns its schema, migrations and private implementation. |
| [internal/platform/](../../internal/platform/README.md) | Infrastructure integrations and reusable patterns. No application protocols or service imports. |
| [internal/shared/](../../internal/shared/README.md) | Small domain rules that deliberately evolve together. |
| [internal/gen/](../../internal/gen/README.md) | Reproducible shared wire bindings. Keep local API types in their service. |
| [dev/](../../dev/README.md) | Generator inputs, goctl templates, local scripts and developer tasks. |
| [build/](../../build/README.md) | Shared image construction and runtime contract. |
| [deploy/](../../deploy/README.md) | Local Compose profiles, dependency setup and optional monitoring assets. |
| [tests/](../../tests/README.md) | Black-box, infrastructure, recovery and compatibility checks. |
| [.github/workflows/](../../.github/workflows/README.md) | Hosted checks built from the same commands developers use locally. |

[ADR 009](../decisions/009-repository.md) defines the build boundary. Each command owns an independent image and an editable black-box test under `services/<service>/smoke/<command>`. Probes may use shared test support and public bindings. They cannot import the implementation they exercise. A service may have several commands. Repository tools build in a separate namespace and never become deployed processes.

Use one root Go module initially. Each service has a primary executable, optional workers, independent images and a release history. No service imports another service's implementation, reads its tables or migrates its database. Local instances may share a database server with distinct databases and roles. Production placement is an operator decision.

## Service layout

The following is the target for a service that actually needs all these roles. Generate only the applicable parts.

```text
services/orders/
├── cmd/
│   ├── orders/main.go
│   └── orders-worker/main.go
├── etc/orders.yaml
├── internal/
│   ├── config/
│   ├── handler/
│   ├── logic/
│   ├── svc/
│   ├── types/
│   ├── domain/
│   ├── repository/
│   ├── clients/
│   └── consumer/
├── migrations/
├── service.profile
└── README.md
```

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

Avoid passing an entire ServiceContext into domain code. A service may use go-zero directly in its adapters. The [generator contract](../../dev/README.md) distinguishes editable scaffolds from regenerated outputs.

## Complete means usable

A capability ships with its configuration, dependency rules, ownership, examples, migration and access needs, telemetry, tests, shutdown behavior and recovery instructions. Removing it must remove its startup requirements. Every guarantee names the component that repairs a failure. No cloud provider, Kubernetes cluster or particular production topology is mandatory.
