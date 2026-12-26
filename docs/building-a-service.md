# Building a service

[Product vision](vision.md) · [Architecture](architecture/README.md) · [Pattern studies](patterns/README.md) · [Technology stack](technology.md) · [Decisions](decisions/README.md)

Use this guide and the nilshift platform packages to build a backend with a coding agent. Start with one user action and decide who can perform it, what must commit together, and what the caller can do after a lost reply. The examples verify these guarantees across the platform.

**Start at Layer 2.** Use the platform's process runners and workflow helpers for standard APIs, workers and migrators. Use individual Layer 1 bricks when the product needs different semantics, such as a reservation whose business key already enforces uniqueness or a transport with its own shutdown protocol.

## 1. Start from one shared platform copy per product

Copy the full platform library, parameterized container build, and deployment/observability templates **once** into the root of the new product repository and set the product's own Go module path ([ADR 003](decisions/003-distribution.md)). Never duplicate platform code inside individual microservices.

Each executable inside the product repository imports only the platform packages it actually needs. Because Go links only imported packages into each binary, a narrow service (such as a worker writing parsed files to PostgreSQL) carries zero bytes, runtime dependencies, migration requirements, or credentials from unused bricks like HTTP, gRPC, caching, or messaging. Unused platform packages can remain on the shelf for future services or be deleted cleanly when the product does not need them.

When moving a service, update its default configuration paths as well as Go imports, OpenAPI import mappings and Protobuf package and output settings. Remove derived bindings and regenerate them from the product's contracts. A second clean generation should produce identical files. Verify the module outside the original workspace without local replacements. Check each executable's dependencies and start it with only the credentials for its role.

## 2. Select capabilities by topology

Start with what must survive a successful commit. A file importer that finishes its work in one PostgreSQL transaction needs a pool and a separate migrator. It can run without an HTTP listener, queue, broker or identity provider.

| Product need | Platform bricks and tools to wire |
| --- | --- |
| External HTTP API | OpenAPI contract + standard HTTP server bindings, hardened HTTP server brick, strict JSON decode and RFC 9457 problem responses, structured logging, optional OTLP telemetry |
| Recover a result after a lost reply | Business uniqueness or a stored receipt in the same transaction. Define which requests are equivalent and check current read access on replay |
| Finish work later in the same service | Enqueue a River job alongside the business change and run a worker with its own database role. Decide what to do if retries run out |
| Multi-service synchronous calls | Protobuf contracts, mTLS unary gRPC server and deadline-budgeted peer client, explicit user token exchange where acting on a user's behalf |
| Notify another service reliably | Store the event identity, destination and encoded bytes in the transactional outbox. Give a separate relay the JetStream publishing credentials |
| React independently to a fact | Use a durable JetStream consumer. Commit the inbox receipt, local decision and any required follow-up together before acknowledging. Add River only for queued follow-up work |
| End-user sign-in | OIDC/OAuth2 Bearer verification for APIs and browser OIDC sessions for web apps, wired through the server's fail-closed auth boundary |
| Optional display cache | Valkey direct client for small, public, delay-tolerant reads outside authorization and write correctness |
| Common external SaaS (email, payments) | Thin provider adapters over official SDKs or standard protocols with explicit delivery and reconciliation rules |

**Choose one settlement mode per Payments database.** Run the matching migrator and worker. The `local` profile records a payment fact. When Inventory depends on payment outcomes, choose `events` to commit the fact and publication job together and run the relay. Workers and relays check the database mode before starting River. Only the release owner can select the mode for an [existing database](operations/README.md#payments-settlement-mode).

Exercise the selected binaries on a fresh database before release. For event delivery, follow a successful payment through to a confirmed reservation and replay the retained event. The reservation must stay confirmed with a single inbox receipt. Every potential River leader must recognize all retained job kinds and schedule payment reconciliation, including during rollback ([ADR 005](decisions/005-delivery-profile.md)).

## 3. Assemble each executable in four steps

1. **Define wire contracts first:** Write OpenAPI schemas for external HTTP routes (for both frontend client generation and server bindings) and Protobuf schemas for inter-service RPCs and versioned events ([ADR 004](decisions/004-contracts.md)). Generate wire bindings with standard tooling and never hand-edit generated output.
2. **Define storage and privileges.** For durable state, supply service-owned schemas, expand-first migrations and least-privilege grants ([ADR 011](decisions/011-postgres.md)). When the application queues mail, use the local mail migration profile to install River and verify both roles. The worker can complete deliveries. A subscriber that creates deliveries needs a different profile.
3. **Choose a process runner.** The runner owns strict configuration loading, redacted diagnostics and signal handling ([ADR 012](decisions/012-runtime.md)).
   * For loopback HTTP, supply the service name, default configuration path and route registration. Handlers receive the configured limits. No database or identity provider is required.
   * For a Bearer API backed by PostgreSQL, supply the service settings and base scope, validate product settings and mount routes using the application pool. Supply a startup schema check and a storage access check that runs at startup and on every readiness probe. The runner owns identity trust. As you acquire each extra resource, register its cleanup immediately, then its access check. This lets the runner unwind even a partially built service.
   * For custom lifecycles, unwind partial startup in reverse order. After a successful drain, release clients and trust, flush telemetry and close storage pools last under a deadline. If handlers outlive the drain budget, exit with a failure while their dependencies remain available.
4. **Connect each operation to its policy.** For a protected JSON command, register the generated route with the action's required scopes and authorization check. The policy admits the caller before parameter binding. The typed adapter uses that policy's caller, normalizes the bound operation key and strictly decodes the body within the route and server limits. Supply the product operation, the error mapping and the success writer. Only one path writes a response.

Size admission limits, worker concurrency and connection pools against the service's bottleneck resource. Keep telemetry and shutdown hooks at the process boundary. Keep secrets and personal data out of diagnostics.

### Recover a write by key

Scope each key to the tenant, caller and operation. Check shared domain rules before receipt lookup. On a miss, recheck mutable permissions in the transaction and prepare the response and receipt without writing business data. The runner elects a single writer. Only that writer applies the change and queues any required work in the same transaction.

Choose the obligation when assembling the executable. A local mail producer registers its delivery and queue access checks for startup and readiness. Supply the product's delivery identity, template and deadline. A new command must create a new delivery and job or roll back. For an independent subscriber, the producer records a publication job instead. The subscriber verifies duplicate events against its inbox before acknowledging them. Keep provider and broker calls outside the transaction and their credentials with the processes that use them.

On replay, validate the saved response and check current access to the original object before comparing intent. The product decides which fields change the meaning of the request. If the commit or saved result is uncertain, reconcile under the original key ([ADR 004](decisions/004-contracts.md)).

### Distinguish replay, repair and a new request

| Caller intent | Product decision | Durable effect |
| --- | --- | --- |
| Recover an invitation after a lost reply | Check access to the saved invitation and compare the original recipient | Return the creation receipt and leave delivery alone |
| Ask for another invitation email | Expose a separate bodyless operation only in the local mail contract. Check the original creator's current permissions and sending limit | Store a new receipt and queue a distinct delivery for the same invitation. Replaying this request consumes no additional slot |
| Repair a failed send | Reconcile provider evidence and check the remaining delivery window | Keep the original delivery identity and provider key |
| Repeat a reservation through a different transport | Resolve the same customer and office, recheck room access and compare the room under the original key | The reservation itself records the decision. Only the winning insert queues a confirmation |

Use the direct HTTP path for a bodyless request. Keep generated routing and the same authorization policy, validate the bound key and resource identifier, reject unexpected input and map the operation result once. Publish the extension only to clients of an executable that mounts it.

### Optional TypeScript client

With Node and npm available, run `just generate-typescript <openapi.yaml> <client.d.ts>` for your service and use the generated paths with `openapi-fetch`. Regenerate when the service contract changes. The generator and compiler install in a temporary directory. Go builds and ordinary Go checks remain independent of Node. Run `just check-typescript` with local Docker to verify the examples against their HTTP services.

The examples keep requests in memory through a lost reply. A product owns authentication, recovery across restarts, the receipt window and the waiting budget. Preserve the original caller, key and intent securely. Keep credentials and payment tokens out of logs and persisted client state. If the original request cannot be recovered safely, retain the operation reference for reconciliation. Treat generated types as compile-time checks. Reject monetary values outside JavaScript’s safe integer range or use an exact representation end to end.

## 4. Morning handoff checklist

Before declaring a backend ready for frontend integration and deployment ([ADR 007](decisions/007-release.md)), deliver:

* Valid, up-to-date OpenAPI (and Protobuf) contracts verified against regenerated bindings.
* Service-local SQL migrations, least-privilege role grants, and runnable configuration templates.
* Working liveness and readiness probes, redacted structured logs, and standard OpenTelemetry metrics matching the portable alert rules.
* Falsifiable unit and integration tests exercising real transport, storage, and failure paths (including unknown commit outcomes and graceful shutdown).
* Parameterized non-root container build inputs and operator recovery guidance for irreversible side effects.
