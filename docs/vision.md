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

Use the next example to challenge the design. If an agent has to reconstruct the same failure handling from another service, the toolkit may be missing a reusable mechanism. If two callers use the same few Go statements but own different decisions, keep those decisions local.

For example, [Notes](../examples/notes/internal/notes/rename.go) and [Orders](../examples/messaging/orders/internal/repository/draft.go) both use [the PostgreSQL transaction helpers](../internal/platform/postgres/transaction.go). If a timeout hides the outcome of a commit, both need the same classification. A fix to that classification belongs in one place. Notes still decides what constitutes a changed revision. Orders still decides when to record a draft and its publication obligation.

Ask where a correction would have to land. When several callers need the same fix, first look for a native API that handles the case. If it leaves a gap, share that behavior in an internal package. Keep different failure policies visible at the call site.

## How agents assemble a backend

Copy the needed source, configuration, migration inputs and tests. Wire them with ordinary Go. Use goctl, Buf and protoc for contract-derived code. The resulting product owns its copy and can build, test and evolve without the original checkout.

An agent starting at the [adoption guide](development/README.md#use-a-pattern-in-a-product) should be able to identify the reusable code, see a real caller and find a check of that same implementation. Keep synthetic identities and fault injection visibly separate from what the product takes. A passing test demonstrates behavior. The remaining work in the next service tells us how much of the problem we solved.

Prefer go-zero where it reduces total work. Use native APIs directly. For example, configure logging, correlation and redaction once and let callers use the logger’s own API. A PostgreSQL package can set up pools while business operations use native pgx transactions.

Share a fix once across the callers in one product. An agent can port the fix to another product when needed. Independent copies can diverge. We accept that cost to keep products free of central library releases and template synchronization.

## One email, two useful designs

The [mail integration](roadmap.md#p2-deliver-an-email-and-reuse-the-components) is a target. The agent and the product owner choose the architecture. A component should work in a monolith or across services wherever its guarantee makes sense.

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
