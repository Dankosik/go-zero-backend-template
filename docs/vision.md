# Product vision

[Building a service](building-a-service.md) · [Source ownership](decisions/003-distribution.md) · [Backend handoff](decisions/007-release.md) · [Architecture](architecture/README.md)

**Give an AI agent this repository and a product brief tonight. By morning, deliver a working production backend ready for frontend integration and deployment.**

This repository is a personal backend factory built for autonomous AI agents shipping real commercial products. In a new product, the agent should focus exclusively on domain rules—contracts, schemas, permissions, contention races, and cancellation semantics—while reusing proven, fail-closed platform bricks for serving, sign-in, reliable writes, durable background work, messaging, and common external integrations.

## What we solve once

Start from a real user action: an authenticated actor performs a protected write. The server authorizes the call, commits state atomically, and returns a durable reference; a permitted retry recovers a lost reply, while revoked access blocks retrieval.

| Reuse from this repository | Design per product |
| --- | --- |
| Hardened HTTP/gRPC serving, strict config, redacted logging, and standard OTel | API endpoints, OpenAPI/Protobuf contracts, and service boundaries |
| Identity provider integration, fail-closed auth wiring, and transport trust | Accounts, enrollment, organizations, roles, and action permissions |
| Database pool management, transactions, and safe commit classification | Tables, queries, uniqueness rules, and replay semantics |
| Durable jobs, transactional outbox publication, and inbox deduplication | Which business changes emit events and how consumers react |
| Thin provider adapters over official SDKs and open protocols (transactional email via API or mandatory-TLS SMTP, payment gateway inquiry patterns) | Recipients, templates, billing rules, timing, and cancellation policies |

Ten products can have ten domain models while sharing one proven operational foundation.

## Deep standard bricks, not a framework

Start at the call site: business handlers must read like plain Go and contain only business logic, transaction boundaries, and domain error mapping.

* **Build deep, opinionated bricks:** Encapsulate every error-prone technical pipeline once inside the platform (TLS, timeouts, admission limits, probes, telemetry, redaction, shutdown) so agents cannot misassemble infrastructure or drift across services.
* **Keep standard Go seams:** Expose standard Go types at every brick boundary rather than proprietary routers, hidden lifecycles, or manual per-handler telemetry hooks.
* **Prefer stdlib and mature libraries:** Build on Go stdlib, standard contract generators, official OpenTelemetry instrumentation, and official SDKs for common SaaS—never hand-rolled engines or heavy wrappers.
* **High rigor without absurdity:** Enforce real commercial reliability, but revisit any local constraint that forces heavy workarounds around standard libraries.

## How backends are assembled

Products copy the full platform library once ([ADR 003](decisions/003-distribution.md)) and wire only the capabilities each executable uses through ordinary Go imports ([Building a service](building-a-service.md)). Full copies remain modular at the binary level: a stateless HTTP service still builds and runs without database or broker credentials.

* Keep reusable platform bricks clearly separated from synthetic test identities, fault-injection harnesses, and verification examples.
* Treat the service assembly guide and platform packages as the primary source of truth for building products; keep examples minimal and focused on verifying the platform itself.

## Two topologies, equally first-class

Products frequently start either as a single service or as multiple cooperating services from day one, using the same durability and recovery semantics without rewriting business rules:

* **Single service (no broker):** Commit business state and a durable local job in one PostgreSQL transaction; a background worker executes after commit.
* **Independent services:** Communicate synchronously over unary gRPC with mTLS and explicit user delegation, and asynchronously via transactional outbox → JetStream → transactional inbox with deduplication.

Prefer self-hostable open source and open protocols. Where external SaaS providers are unavoidable (such as transactional email or payment gateways), ship thin adapters over official SDKs or standard protocols so switching providers leaves business rules intact after re-checking retry and confirmation semantics.

## Where the backend ends

Per [ADR 007](decisions/007-release.md), backend handoff delivers application code, OpenAPI/Protobuf wire contracts, schemas, role grants, broker profiles, container build inputs, health checks, dashboards, alert rules, and recovery guidance. Infrastructure owns hosting, secrets, certificates, rollout, monitoring stacks, and backups; frontend consumes the OpenAPI contract.

Design the production path first and verify it locally against isolated dependencies.

## How much is enough

Handle commercial failures: bound waits, serialize concurrent writes, survive restarts, surface exhausted retries, and give operators safe next actions. On lost replies—from a database commit, broker publish, or external provider—separate confirmed failure from unknown outcome before repeating; guard against data loss, unauthorized access, and duplicate irreversible side effects.

## What to build and what to remove

Build reusable bricks proactively for future products, but subject every mechanism to the **overnight-agent test**: keep a brick only if an agent building a new product would otherwise have to write that technical plumbing itself or would silently miss a production failure mode. Otherwise delete code, config, tests, CI rules, and docs completely. The template carries no compatibility promise; deployed products own their data, pending work, and client obligations.
