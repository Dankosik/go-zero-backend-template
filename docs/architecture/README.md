# Architecture and ownership

[Product vision](../vision.md) · [Messaging](messaging.md) · [Technology stack](../technology.md) · [Decisions](../decisions/README.md)

Backends built from this template use ordinary Go packages and [product-owned source](../decisions/003-distribution.md). A product can start as a single monolith making direct Go function calls and split services only when data ownership, failure isolation, or independent release cadence requires an explicit network boundary.

## Four layers of ownership

| Layer | Owns | Delegates |
| --- | --- | --- |
| Business services | Use cases, data schema, transaction boundaries, permissions, contracts, freshness rules, event meaning | Transport plumbing, pool lifecycle, scheduling mechanics, signal redaction |
| Reusable patterns | Cross-technology coordination (atomic enqueue, replay election, deduplication, recovery state machines) | Business rules, payload schemas, operator approvals |
| Technology foundation | go-zero conventions, strict transport/config defaults, specialist database/cache/broker clients | Product policy, deployment credentials |
| Backend delivery | Contract generation, static/boundary checks, tests, container build inputs, portable observability definitions | Provisioning, hosting, secrets, backups, rollouts, paging |

Removing a capability removes its startup requirements and credentials: a stateless HTTP service needs no database, cache, or broker, and a database-backed API with local jobs needs no message broker.

## Conceptual service layout

Keep generated contract bindings separated from handwritten code, inject only the dependencies a command actually uses, and keep infrastructure clients at the edges of business logic:

| Concern | Responsibility |
| --- | --- |
| Entry point & configuration | Parse and validate typed config, verify startup trust and permissions, wire explicit dependencies, unwind partial startup on error, own graceful shutdown. |
| Transport handlers & wire types | Authenticate callers, enforce payload bounds and strict decoding, map domain outcomes to uniform public problems without leaking internals. |
| Use-case logic | Enforce action and resource authorization, define transaction boundaries, apply dependency failure and partial-degradation policies. |
| Domain rules | Encapsulate invariants that have independent meaning or multiple entry points; keep straightforward single-path rules directly in use-case logic. |
| Storage & migrations | Own service-local tables, constraints, and least-privilege queries; execute atomic writes on a single transaction handle; apply DDL solely via an out-of-band migrator. |
| Outbound clients & consumers | Adapt peer RPC replies into verified domain values (checking presence, bounds, and response consistency); decode incoming events and invoke business rules through an inbox. |

## Synchronous boundaries and partial degradation

* **HTTP and RPC separation:** Use REST over HTTP for external clients and unary gRPC over mTLS for service-to-service calls across ownership boundaries. Keep workload identity distinct from end-user identity; use explicit audience-scoped token exchange when a service acts on a user's behalf ([ADR 004](../decisions/004-contracts.md)).
* **Lookup before peer, peer outside transaction:** On idempotent writes, check authorization and existing saved decisions locally before calling downstream peers. Keep remote calls outside database transactions so peer latency never holds database locks or pool slots.
* **Deadline budgets:** Reserve completion time from the incoming request deadline for local persistence and response writing before dispatching outbound peer calls; run independent reads concurrently and cancel remaining peers when a mandatory read fails ([ADR 012](../decisions/012-runtime.md)).
* **Explicit partial-data rules:** Only independent display or preview paths may degrade by omitting an optional peer's data explicitly (never substituting zero or stale cached values for missing prices, permissions, or identities). Required dependencies fail explicitly.
* **Readiness matches routed promises:** Liveness verifies the process responds; readiness verifies admission is open and required dependencies can serve real operations. Keep optional caches and telemetry collectors outside readiness, and avoid route-wide circuit breakers that would block local idempotent replays during a downstream outage.

## Data and cache boundaries

* **One database per service:** Services never read or write each other's tables directly or share migrations ([ADR 011](../decisions/011-postgres.md)). Cross-service reactions travel through explicit RPCs or durable events ([Messaging](messaging.md)).
* **Atomic local state:** Commit business mutations, idempotency receipts, and local durable work in one database transaction. Classify commit failures explicitly into confirmed rollback versus unknown outcome so callers reconcile rather than repeating blindly.
* **Optional non-authoritative cache:** Cache only small, public, delay-tolerant display reads with bounded staleness and reserved database capacity for writes and readiness ([ADR 008](../decisions/008-cache.md)).

## Complete means usable

Every adopted capability ships with explicit configuration bounds, least-privilege roles, redacted diagnostics, ordered shutdown, and a named recovery path. No specific cloud provider, Kubernetes distribution, or service mesh is required.
