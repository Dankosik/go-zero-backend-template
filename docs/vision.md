# Product vision

[What works today](roadmap.md#current-state) · [What to build next](roadmap.md#delivery-order) · [Source ownership](decisions/003-distribution.md) · [Backend handoff](decisions/007-release.md)

**Give an AI agent this repository and a product brief tonight. By morning, deliver a working backend ready for frontend integration and deployment.**

In a booking product, the agent focuses on room-reservation permissions, last-slot races and refund-eligible cancellations—reusing proven sign-in, reliable writes and email recovery. This overnight benchmark defines handoff readiness: serve the client contract, handle failures and ship runnable settings and checks; live deployment stays the owner’s verification.

## What we solve once

Start from a user action: an admin signs in and invites a colleague. The server authorizes the call, commits the invitation and returns an ID; a permitted retry recovers a lost reply while revocation blocks retrieval.

| Reuse from this repository | Let the agent design for the product |
| --- | --- |
| Identity provider integration and a verified caller | Accounts, enrollment and the user model |
| Access checks for actions and resources | Organizations, membership, roles and who may invite someone |
| Connection setup, transactions and safe retries | Tables, queries, uniqueness rules and the meaning of a repeated request |
| Durable work, publication and deduplication | Which business change creates an event and how to react |
| Email submission, attempt tracking and recovery | Recipient, content, timing and cancellation rules |

Ten products can have ten account models while sharing one caller-verification path.

## Design for the next service

Start at the call site: keep business rules, transaction boundaries and failure handling visible. Shorter helpers help only if callers still know what committed and what can safely repeat.

**Where does the next fix belong?** Give behavior shared across callers one implementation—checking stdlib, go-zero and mature dependencies first ([AGENTS.md](../AGENTS.md#product-principles)). [Notes](../examples/notes/internal/notes/rename.go) and [Orders](../examples/messaging/orders/internal/repository/draft.go) share [PostgreSQL transaction helpers](../internal/platform/postgres/transaction.go): ambiguous commit-timeout classification belongs there, while Notes owns revision rules and Orders owns draft/publication decisions.

Extract a cohesive package when it removes repeated failure handling; keep similar code local when callers choose differently (lost provider replies trigger payment inquiry vs safe email retry). Judge by work left to the next service and total change, test and operating cost.

## How agents assemble a backend

Products own [the platform](../internal/platform/README.md) whole or per package ([ADR 003](decisions/003-distribution.md)) via the [adoption guide](development/README.md#use-a-pattern-in-a-product), generating contracts with `goctl`, Buf and `protoc`; full copies still run a single HTTP process without a database or broker.

* Keep reusable code, caller and test traceable; visibly separate synthetic identities and fault controls from production code.
* Prefer go-zero where it lowers total work, exposing native APIs: configure logging, correlation and redaction once for native logger calls; share pool setup while business ops use native `pgx` transactions.

## One email, two useful designs

The [mail examples](roadmap.md#p2-deliver-an-email-and-reuse-the-components) reuse one worker across two architectures:

* **One application (no broker):** Commit invitation and River job in one PostgreSQL transaction; worker sends after commit.
* **Independent services:** Commit [Outbox obligation](../internal/platform/outbox/README.md#service-author-experience); relay publishes to JetStream; consumer commits [Inbox receipt](../internal/platform/inbox/README.md) and mail job before ACK.

Prefer self-hostable open source and open protocols. External email is an exception: isolate provider calls so switching (e.g. Yandex Postbox to Resend) leaves business rules intact—rechecking retry/confirmation semantics.

## Where the backend ends

Per [ADR 007](decisions/007-release.md), backend handoff delivers integrations, schemas, grants, streams, identity settings, images, health checks, dashboards, alerts and recovery guidance; infrastructure owns hosting, secrets, certs, rollout, monitoring and backups; frontend consumes the API.

Design the production path first and verify that code locally with isolated dependencies. Real users need application login (test issuers only verify sign-in); an interactive dev CLI adds nothing.

## How much is enough

Handle commercial failures: bound waits, serialize concurrent writes, survive restarts, surface exhausted retries and give operators safe next actions. On lost provider replies, separate confirmed failure from unknown outcome before repeating; guard against data loss, unauthorized access and double charging.

Use focused integration tests with minimal domain logic (Saga: reservation, simulated payment, interrupted compensation); stop when removing a step hides a failure or recovery. Product owners set stricter SLAs.

## What to remove

Keep a mechanism only if we would build it today to save agents solving a real problem again; otherwise delete code, config, tests, CI and docs. The template carries no compatibility promise; deployed products own their data, pending work and client obligations.
