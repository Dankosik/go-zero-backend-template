# Architecture and ownership

[Overview](../../README.md) · [Technology](../technology.md) · [Decisions](../decisions/README.md) · [Roadmap](../roadmap.md)

Assemble backends with ordinary Go and [product-owned source](../decisions/003-distribution.md): direct package calls in a monolith, or data-isolated services behind explicit contracts using the same code.

## Implemented local path

* **HTTP:** [Invitations](../../examples/invitations/internal/app/server.go) and [Standalone](../../examples/standalone/cmd/standalone/main.go) share the HTTP stack ([runtime decisions](../decisions/foundation.md#protected-transports), [operating contract](../operations/README.md#protected-service-runtime)). Standalone needs only YAML, no store; Invitations adds HTTPS, Bearer trust verification and database rights checks.
* **Messaging:** Follow the [Messaging guide](messaging/README.md) (ownership and acceptance boundaries) and [qualification evidence](messaging/qualification.md). [Orders and Audit](../../examples/messaging) run explicit workers, configs and database logins; integration tests add synthetic data and effect probes.
* **Unary RPC:** [Quotes](../../examples/rpc/quotes/cmd/quotes/main.go) (go-zero REST) and [Rates](../../examples/rpc/rates/cmd/rates/main.go) (unary [gRPC server](../../internal/platform/peer/server.go)) run separately; selecting a peer adds a typed client. Each API owns [readiness](../decisions/foundation.md#signals-and-recovery) ([runtime overrides](../decisions/foundation.md), [goctl generation](../../dev/README.md)):
  1. [Quote handler](../../examples/rpc/quotes/internal/handler/quotehandler.go): strict JSON, presence checks, public error mapping, single-lookup assembly.
  2. [Use case](../../examples/rpc/quotes/internal/logic/quotelogic.go): validates source, tier, amount before RPC; free path stays local; transport-independent fee/rounding math.
  3. [Rates adapter](../../examples/rpc/quotes/internal/clients/rates.go): calls shared stub, checks presence and tier; Quotes bounds rate before multiplication; [Rates logic](../../examples/rpc/rates/internal/logic/getratelogic.go) owns prices.
  4. [ServiceContext](../../examples/rpc/quotes/internal/svc/servicecontext.go): owns one client connection, closed after REST drain; no cross-service imports.

## Four responsibilities

Per [ADR 011](../decisions/011-postgres.md), each service owns its pool and shutdown ([Notes](../../examples/notes)), budgets for [authorization waits](adoption/postgres.md) and passes one active `pgx.Tx` to transaction participants (no alternate connection).

| Layer | Owns | Delegates |
| --- | --- | --- |
| Business services | Use cases, data, transaction boundaries, permissions, contracts, freshness, event meaning | Scheduling, connections, transport plumbing, diagnostics |
| Reusable patterns | Cross-technology coordination (atomic enqueue, replay, deduplication, recovery) | Domain decisions, protocols |
| Technology foundation | go-zero/goctl conventions, specialist storage/delivery clients | Product policy, deployment credentials |
| Backend delivery | Contract generation, tool versions, tests, builds, config specs, diagnostics | Provisioning, deployment, backups, operations |

Example: a service passes `pgx.Tx` to Outbox; the package records the obligation, a worker delivers/retries, and the [infrastructure owner](../decisions/007-release.md) runs database and broker.

## Choose the simplest suitable API

Prefer go-zero where it reduces work; keep native APIs accessible ([ADR 001](../decisions/001-go-zero.md)).

| Responsibility | First choice | Template responsibility |
| --- | --- | --- |
| HTTP | go-zero REST + goctl | Public errors, authorization order, body limits, strict input per operation. |
| [RPC service client design](service-clients/README.md) | grpc-go + generated bindings | Protobuf compatibility, deadlines, peer identity, message bounds, reply checks. |
| Configuration and assembly | `conf`, typed config, `ServiceContext` | Cross-field validation, selected-only resources, explicit constructors. |
| Logging and telemetry | `logx`, unsampled correlation; [OTLP](../decisions/006-observability.md) optional | One exporter per signal, redaction, no duplicate spans/counters. |
| Discovery and balancing | go-zero clients (targets or discovery) | Local addresses by default; optional registry. |
| Resilience | go-zero middleware, breaker, limits, shedding | [Scope failure history](../patterns/research/circuit-breaker.md#which-calls-should-share-history); [reserve bottlenecks](../patterns/research/bulkhead.md#where-to-reserve-capacity); isolate replays from downstream outages. |
| [Lifecycle](../patterns/research/graceful-shutdown.md#who-accepts-finishes-and-reclaims-work) | Framework startup/shutdown | Register once; order worker, broker, exporter and database shutdown. |

## Repository map

* [Examples](../../examples/README.md): contracts, generated bindings, commands, SQL, business policy.
* [internal/platform](../../internal/platform/README.md): shared mechanisms; internal cross-imports only (never apps or test harnesses).
* [tests](../../tests/README.md): synthetic identities, fault controls. · [dev](../../dev/README.md): generation, checks.

Single runtime module ([ADR 003](../decisions/003-distribution.md), [ADR 009](../decisions/009-repository.md)); isolate storage across services, communicate via contracts and release independently. API and worker share [Jobs](../../internal/platform/jobs/README.md); [`jobs/enqueue`](../../internal/platform/jobs/enqueue/) lets the API enqueue in the caller's transaction without a worker or provider credentials.

## Service layout

Include only called parts; keep full `ServiceContext` out of domain code (adapters may use go-zero directly) and separate [generated files](../../dev/README.md#file-ownership) from edited code.

| Path | Role |
| --- | --- |
| `cmd`, `etc`, `config` | Process entry, config load, prerequisites, startup; no real credentials in examples. |
| `svc` | Compose `ServiceContext`; inject only used dependencies; keep infrastructure clients at edge. |
| `handler`, `types` | Wire format, authentication, request validation, public errors. |
| `logic` | Action authorization, transaction scope, dependency failure policy. |
| `domain` | Invariants with independent meaning or multiple entry points; simple operations stay in `logic`. |
| `repository`, `migrations` | Owned state and database constraints; transaction-bound writes on one handle. |
| `clients` | Map peer replies to local values; verify reply matches request. |
| `consumer` | Decode events; invoke business rules via Inbox. |

## Complete means usable

Ship configuration, dependency rules, ownership, examples, migrations/access, telemetry, tests, shutdown and recovery. Removing a capability removes its startup requirements. Every guarantee names its repair component. No cloud, Kubernetes or fixed topology is mandatory.
