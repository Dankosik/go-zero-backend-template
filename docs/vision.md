# Product vision

[Current capabilities and gaps](roadmap.md#current-state) · [Delivery order](roadmap.md#delivery-order) · [Architecture and ownership](architecture/README.md)

**Imagine deciding tonight to launch a room booking service.** By morning, someone should be able to sign in to the app, book a room and receive a confirmation. The hard product question is what happens when two people try to reserve the last room. The team should be able to reuse the sign-in, transaction and email components from its previous product.

That is our target for Go and go-zero. The scenarios below describe the experience we want. The [roadmap](roadmap.md#current-state) records what has actually been demonstrated. A launch in one evening remains an unmeasured goal.

## Production first, agent-assisted development

Start with the person using the product. Describe their action, follow the request through the deployed server and decide what the person can safely do after success, rejection or a lost response. Design configuration, trust, diagnostics and recovery with that first operation.

An AI agent assembling a product can import a package, register a handler and edit configuration. The toolkit should solve the problems that ten services would otherwise tackle ten different ways. How does a retry recover a committed result? What happens to a promised email when a worker stops? Where can an operator find out?

Use mature tools and libraries directly where they cover the requirement. Share recurring coordination in Go packages. Keep generation where it earns its cost, such as reproducible bindings from a contract. Before building a new CLI, generator or wrapper, show the recurring error it prevents or the time it saves compared with an agent making the change directly. A useful pattern stays available in the repository even when an individual product has no reason to run it.

## First, invite a colleague

An administrator opens the product, signs in and invites a colleague. The server checks membership and permission, saves the invitation and returns its ID. If the reply is lost, an authorized retry recovers the original invitation. After access is revoked, the same request cannot disclose the saved result. The colleague receives an email.

| Product decision | Reusable server behavior |
| --- | --- |
| Who can sign up and how do existing customers sign in? | Integrate a production identity provider. Define what the app, provider and backend each handle. Map a verified identity to the right account and supply the current user to protected operations. |
| Who can invite someone to this team? | Check the service’s action and resource policy on each request. Distinguish the caller’s service identity from the user it represents. |
| What counts as a repeat invitation? | Commit the decision and the change together. Handle concurrent attempts and return a known outcome after a lost reply. |
| Which dependency is essential? | Connect by service name, bound the wait, propagate cancellation and report which operations remain available during an outage. |
| Who gets the email and when does it expire? | Persist the send request, render the template, call the provider and make uncertain outcomes visible. |

A team chooses its product policies and supplies deployment settings such as trusted issuers, credentials and sender domains. The reference integration should explain exactly what the application must send and what the server returns. A developer login command would leave the product’s sign-in flow unresolved.

## One email, two useful designs

**When Invitations owns delivery**, save the invitation and a durable River job in the same PostgreSQL transaction. A worker calls the mail provider after commit. If the process stops first, the job is still there.

**When Notifications owns delivery independently**, Invitations saves an [Outbox obligation](../internal/platform/outbox/README.md#service-author-experience) with the invitation. A relay publishes the event to JetStream. Notifications commits an [Inbox receipt](../internal/platform/inbox/README.md) and a mail job together before acknowledging the event. Redelivery then finds the receipt.

Both designs use the same mail worker. When someone asks “Where is my invitation?”, the operator should be able to follow the request from the database to the provider. If the provider accepted the email and its reply disappeared, the operator needs a way to check the original attempt or see why sending again risks a duplicate.

## What counts as working

Local tests and CI exercise the server implementation we intend to ship. An isolated issuer, test mailbox or simulated provider can supply a controlled dependency. Keep test identities and shortcuts out of product exports. A local exercise can demonstrate that a worker resumes after a crash. It cannot prove that a particular provider delivered the message.

Each capability needs a working server integration and a way to verify its behavior. [Deployment qualification](roadmap.md#p4-upgrade-release-and-recover) checks the selected environment, real provider settings, artifact, recovery procedures and operating limits. State which outcomes remain unverified when those inputs are unavailable.

## The second product is the test

Build Bookings in a fresh repository. Write the rule that prevents overlapping reservations and change the confirmation email. Reuse the sign-in integration, transaction handling, mail worker and diagnostics. Keep each service independently deployable with its own data.

Measure elapsed time from the product brief to a user completing a booking in the deployed app and receiving confirmation. Report time spent on business rules, repeated infrastructure work and external setup separately. If only a rehearsal ran, report its scope and leave the launch time open.

Then fix a delivery bug. Within one product, change the shared implementation once and verify both services. A separate product needs a [reviewed upgrade](decisions/003-distribution.md#distribution-trade-offs) that preserves its edits. Generating a copy of the retry algorithm in every service makes the first day easy and the first fix expensive.

## How to decide whether a change helps

Ask what the next product would have to rebuild if we removed the mechanism. One service can send mail without a broker. A product with independent subscribers can use the same worker alongside Outbox and Inbox. Both paths should be available without imposing the second product’s dependencies on the first.

Use [reference services](../services/README.md) to teach decisions that depend on the business. In the planned shop, a simulated payment succeeds and the reply disappears. The toolkit should persist the attempt and resume the status check after a restart. The shop decides when it is safe to release stock. A timeout alone cannot answer that question.

The [reuse criteria](roadmap.md#when-a-capability-is-ready) apply from the first implementation through the next product and the first shared fix.
