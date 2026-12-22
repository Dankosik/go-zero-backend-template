# Product vision

[What works today](roadmap.md#current-state) · [What to build next](roadmap.md#delivery-order) · [Source ownership](decisions/003-distribution.md) · [Backend handoff](decisions/007-release.md)

**Give an AI agent this repository and a product brief tonight. By morning, the goal is a working backend ready for a frontend and deployment.**

Imagine a booking product. The agent should spend its time on questions like who can reserve a room, what happens when two people request the last slot and which cancellations qualify for a refund. It should be able to take a proven implementation of sign-in, reliable writes and email delivery into that product.

The overnight target is an ambition to measure. The backend is ready to hand over when it serves its client contract, handles the relevant failures and comes with the settings and checks needed to run it. A live deployment requires separate verification by its owner.

## What we solve once

Start with a user action. An administrator signs in and invites a colleague. The server verifies permission, saves the invitation and returns an ID. If the reply disappears, a permitted retry recovers the original result. Revoking access prevents the caller from retrieving it again.

| Reuse from this repository | Let the agent design for the product |
| --- | --- |
| Identity provider integration and a verified caller | Accounts, enrollment and the user model |
| Access checks for actions and resources | Organizations, membership, roles and who may invite someone |
| Connection setup, transactions and safe retries | Tables, queries, uniqueness rules and the meaning of a repeated request |
| Durable work, publication and deduplication | Which business change creates an event and how to react |
| Email submission, attempt tracking and recovery | Recipient, content, timing and cancellation rules |

Ten products can have ten different account models. Each should be able to reuse the same technical approach to verifying a caller.

## Design for the next service

Start with the call site. What should the service author write to complete a real user action? Leave the business decision, transaction boundary and handling of meaningful outcomes visible. A shorter call is useful only if the caller can still tell what committed and what is safe to repeat.

**Where would the next fix belong?** If the same correction should reach several callers, give that behavior one implementation. Check the standard library, go-zero and existing dependencies first. Prefer a mature library when it covers the failure and reduces the work of maintaining the solution across products.

For example, [Notes](../examples/notes/internal/notes/rename.go) and [Orders](../examples/messaging/orders/internal/repository/draft.go) both use [the PostgreSQL transaction helpers](../internal/platform/postgres/transaction.go). If a timeout hides the outcome of a commit, both need the same classification. A fix to that classification belongs in one place. Notes still decides what constitutes a changed revision. Orders still decides when to record a draft and its publication obligation.

When a gap remains, extend a cohesive package or create one with a clear responsibility. A new package is worthwhile when it saves services from rebuilding the same mechanism. Similar code can stay local when callers need different decisions. A lost provider reply, for example, can require a payment inquiry while an email delivery may still qualify for a safe retry. Keep that choice visible.

Judge the result by the work left to the next service and the cost of changing, testing and operating the component. A short copy recipe is a poor trade if every new caller has to reconstruct failure handling.

## How agents assemble a backend

[The platform](../internal/platform/README.md) is a modular internal library. An agent can take it whole or bring over the packages needed by one operation and its tests. In either case, the product owns the source. Its services can share the same implementation through ordinary Go imports and release independently.

Choose the application's contracts, configuration, migration inputs and processes for the product. Use goctl, Buf and protoc for contract-derived code. A product can own the entire library and still run a single HTTP process without a database or broker.

An agent starting at the [adoption guide](development/README.md#use-a-pattern-in-a-product) should be able to identify the reusable code, see a real caller and find a check of that same implementation. Keep synthetic identities and fault injection visibly separate from what the product takes. A passing test demonstrates behavior. The remaining work in the next service tells us how much of the problem we solved.

Prefer go-zero where it reduces total work. Use native APIs directly. For example, configure logging, correlation and redaction once and let callers use the logger’s own API. A PostgreSQL package can set up pools while business operations use native pgx transactions.

Each product can build, test and evolve without this repository. [ADR 003](decisions/003-distribution.md) explains how to share a fix within one product and port it selectively to another.

## One email, two useful designs

The [mail examples](roadmap.md#p2-deliver-an-email-and-reuse-the-components) illustrate how the same component serves two designs. The agent and the product owner choose the architecture.

**One application.** Save the invitation and a River job in the same PostgreSQL transaction. A worker sends the email after commit. This path needs no broker.

**Independent services.** Save an [Outbox obligation](../internal/platform/outbox/README.md#service-author-experience) with the invitation. A relay publishes to JetStream. The receiving service commits an [Inbox receipt](../internal/platform/inbox/README.md) and a mail job together before acknowledging the event.

Both use the same mail worker. Prefer self-hostable open source and interoperable protocols. External mail delivery is a reasonable exception. Provide one working integration and isolate provider-specific calls. Switching from Yandex Postbox to Resend, for example, should leave the business rules intact. Recheck retry and confirmation semantics when changing providers.

## Where the backend ends

A backend handoff should supply server integrations, schemas, required grants, stream definitions, identity settings, buildable images, health checks, dashboards, alert rules and recovery guidance. A separate infrastructure repository owns provisioning, hosting, secrets, certificates, rollout, monitoring services and backups. The frontend consumes the documented API.

Design the production path first. Local checks exercise that same code with isolated dependencies. A test issuer can help verify sign-in. A real user still needs a working application login. An interactive developer CLI adds nothing to that result.

## How much is enough

Handle the failures of a typical commercial application. Bound waits, protect concurrent writes, survive restarts, expose exhausted retries and give operators a safe next action. When a provider’s reply is lost, distinguish confirmed failure from an unknown outcome before repeating the effect. Rare but credible risks of data loss, unauthorized access or double charging deserve protection.

Use a focused integration test when it exposes the guarantee. Add only enough business logic to demonstrate what the test cannot show. For a Saga, a reservation, simulated payment and interrupted compensation can be sufficient. Stop when removing another step would hide an important failure or its recovery.

The product owner specifies stronger guarantees for a particular workload or recovery objective.

## What to remove

Ask whether we would build the mechanism today. Keep it when it solves a real problem that an agent would otherwise have to solve again. When a requirement has no such consumer or failure, remove it together with its code, configuration, tests, CI and documentation. The template has no backward compatibility requirement. A deployed product owns its own data, outstanding work and promises to its clients.
