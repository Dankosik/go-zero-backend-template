# Product vision

[Source ownership](decisions/003-distribution.md) · [Backend handoff](decisions/007-release.md) · [Architecture](architecture/README.md)

**Give an AI agent this repository and a product brief tonight. By morning, deliver a working backend ready for frontend integration and deployment.**

In a real product, the agent should focus on domain rules—permissions, contention races, and cancellation semantics—while reusing proven sign-in, reliable writes, durable background work, and recovery paths. This overnight benchmark defines handoff readiness: serve the client contract, handle commercial failures, and ship runnable configuration and checks; live environment verification stays with the deployment owner.

## What we solve once

Start from a real user action: an authenticated actor performs a protected write. The server authorizes the call, commits state atomically, and returns a durable reference; a permitted retry recovers a lost reply, while revoked access blocks retrieval.

| Reuse from this repository | Design per product |
| --- | --- |
| Identity provider integration and verified caller extraction | Accounts, enrollment, and the user model |
| Authorization wiring and transport trust boundaries | Organizations, membership, roles, and action permissions |
| Connection management, transactions, and safe commit classification | Tables, queries, uniqueness rules, and replay semantics |
| Durable jobs, transactional publication, and deduplication | Which business changes emit events and how consumers react |
| External provider transport, attempt tracking, and recovery hooks | Recipients, templates, business timing, and cancellation rules |

Ten products can have ten account and domain models while sharing one caller-verification and reliability foundation.

## Design for the next service

Start at the call site: keep business rules, transaction boundaries, and failure handling visible. Shorter helpers help only if callers can still see what committed and what can safely repeat.

* Give behavior shared across callers one implementation—checking stdlib, go-zero, and mature dependencies first.
* Extract a cohesive platform package when it removes repeated technical failure handling; keep similar code local when callers choose different business policies (for example, payment inquiry versus email retry after a lost provider reply).
* Judge every abstraction by the work left to the next service and total change, test, and operating cost.

## How backends are assembled

Products copy the full platform library or selected packages ([ADR 003](decisions/003-distribution.md)) and wire them through ordinary Go imports, using standard contract generators for HTTP, RPC, and events. Full copies remain modular: a stateless HTTP service still builds and runs without database or broker credentials.

* Keep reusable mechanisms, callers, and tests clearly separated from synthetic test identities and fault-injection harnesses.
* Prefer go-zero where it lowers total work while keeping native APIs directly accessible: configure logging, correlation, and redaction once for native logger calls, and share pool setup while business operations use native database transactions.

## One capability, two topologies

The same durable worker and recovery model serves two architectures without changing business rules:

* **Single application (no broker):** Commit business state and a durable local job in one PostgreSQL transaction; a background worker executes after commit.
* **Independent services:** Commit an outbox obligation atomically with business state; a relay publishes to JetStream; each subscriber commits its inbox receipt, local effect, and follow-up work before acknowledging the broker.

Prefer self-hostable open source and open protocols. Where external SaaS providers are unavoidable (such as transactional email or payment gateways), isolate provider calls behind narrow adapters so switching providers leaves business rules intact after re-checking retry and confirmation semantics.

## Where the backend ends

Per [ADR 007](decisions/007-release.md), backend handoff delivers application code, wire contracts, schemas, role grants, broker profiles, container build inputs, health checks, dashboards, alert rules, and recovery guidance. Infrastructure owns hosting, secrets, certificates, rollout, monitoring stacks, and backups; frontend consumes the API contract.

Design the production path first and verify it locally against isolated dependencies.

## How much is enough

Handle commercial failures: bound waits, serialize concurrent writes, survive restarts, surface exhausted retries, and give operators safe next actions. On lost replies—from a database commit, broker publish, or external provider—separate confirmed failure from unknown outcome before repeating; guard against data loss, unauthorized access, and duplicate irreversible side effects.

## What to remove

Keep a mechanism only if we would build it today to save engineers and agents from solving a real problem again; otherwise delete code, config, tests, CI, and docs completely. The template carries no compatibility promise; deployed products own their data, pending work, and client obligations.
