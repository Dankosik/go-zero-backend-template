# Architecture and ownership

[Building a service](../building-a-service.md) · [Product vision](../vision.md) · [Messaging](messaging.md) · [Technology stack](../technology.md) · [Decisions](../decisions/README.md)

Backends built from this repository copy the full platform source ([ADR 003](../decisions/003-distribution.md)) and wire only the capabilities each executable needs through ordinary Go packages. Single-service and multi-service products are equally first-class from day one: start with one binary when one database and local jobs suffice, or split services whenever data ownership, failure isolation, or independent release cadence requires an explicit network boundary.

## Four layers of ownership

| Layer | Owns | Delegates |
| --- | --- | --- |
| Business services | Use cases, data schema, transaction boundaries, permissions, OpenAPI/Protobuf contracts, freshness rules, event meaning | Transport plumbing, pool lifecycle, scheduling mechanics, signal redaction |
| Assembly chassis (Layer 2) | Opinionated process runners (API, worker, relay, subscriber, migrator) and cross-brick workflow orchestrators (atomic enqueue, receipt-based replay election, deduplication, transactional redrive, route policy guards) | Business rules, payload schemas, custom non-standard flows, operational remediation |
| Standard bricks (Layer 1) | Independent fail-closed primitives over stdlib and mature libraries (HTTP and gRPC serving, auth trust, strict exact-case config, standard OTel and redacted logging, specialist database/cache/broker/SaaS clients) | Cross-brick assembly, product policy, deployment credentials |
| Backend delivery | Contract generation, static/boundary checks, tests, container build inputs, portable observability definitions | Provisioning, hosting, secrets, backups, rollouts, paging |

**Dependency direction:** Layer 2 composes Layer 1; Layer 1 never imports Layer 2. Any service or route with non-standard semantics can bypass Layer 2 and call Layer 1 directly. Not wiring a capability removes its startup requirements and credentials: a stateless HTTP service needs no database, cache, or broker, and a database-backed API with local jobs needs no message broker.

## Conceptual service layout

Keep generated contract bindings separated from handwritten code, inject only the dependencies a command actually uses, and keep infrastructure clients at the edges of business logic:

| Concern | Responsibility |
| --- | --- |
| Entry point & configuration | Parse and validate strict exact-case YAML config, initialize redacted logging, wire dependencies in ordered LIFO shutdown sequence, unwind partial startup on error, run cooperative signal-driven shutdown. |
| Transport handlers & wire types | Authenticate callers before parsing protected bodies, enforce payload bounds and strict decoding, map domain outcomes to uniform RFC 9457 problems without leaking internals or scattering manual observability hooks. |
| Use-case logic | Enforce action and resource authorization, define transaction boundaries, apply dependency failure and partial-degradation policies. |
| Domain rules | Encapsulate invariants that have independent meaning or multiple entry points; keep straightforward single-path rules directly in use-case logic. |
| Storage & migrations | Own service-local tables, constraints, and least-privilege queries; execute atomic writes on a single transaction handle; apply DDL solely via an out-of-band migrator. |
| Outbound clients & consumers | Adapt peer RPC replies and external SDK calls into verified domain values (checking presence, bounds, and response consistency); decode incoming events and invoke business rules through an inbox. |

## Synchronous boundaries and partial degradation

* **HTTP and RPC separation:** Use OpenAPI-first REST over HTTP for external clients and Protobuf unary gRPC over mTLS for service-to-service calls across ownership boundaries. Keep workload identity distinct from end-user identity; use explicit audience-scoped token exchange when a service acts on a user's behalf ([ADR 004](../decisions/004-contracts.md)).
* **Lookup before peer, peer outside transaction:** On idempotent writes, check authorization and existing saved decisions locally before calling downstream peers. Keep remote calls outside database transactions so peer latency never holds database locks or pool slots.
* **Deadline budgets:** Reserve completion time from the incoming request deadline for local persistence and response writing before dispatching outbound peer calls; run independent reads concurrently and cancel remaining peers when a mandatory read fails ([ADR 012](../decisions/012-runtime.md)).
* **Explicit partial-data rules:** Only independent display or preview paths may degrade by omitting an optional peer's data explicitly (never substituting zero or stale cached values for missing prices, permissions, or identities). Required dependencies fail explicitly.
* **Readiness matches routed promises:** Outer liveness verifies the process responds without admission or auth checks; outer readiness verifies admission is open and required dependencies can serve real operations. Keep optional caches and telemetry collectors outside readiness, and avoid route-wide circuit breakers that would block local idempotent replays during a downstream outage.

## Data and cache boundaries

* **One database per service:** Services never read or write each other's tables directly or share migrations ([ADR 011](../decisions/011-postgres.md)). Cross-service reactions travel through explicit RPCs or durable events ([Messaging](messaging.md)).
* **Atomic local state:** Commit business mutations, idempotency receipts, and local durable work in one database transaction. Classify commit failures explicitly into confirmed rollback versus unknown outcome so callers reconcile rather than repeating blindly.
* **Optional non-authoritative cache:** Cache only small, public, delay-tolerant display reads with bounded staleness and reserved database capacity for writes and readiness ([ADR 008](../decisions/008-cache.md)).

## Complete means usable

Every adopted capability ships with explicit configuration bounds, least-privilege roles, redacted diagnostics, ordered shutdown, and a named recovery path. No specific cloud provider, Kubernetes distribution, or service mesh is required.
