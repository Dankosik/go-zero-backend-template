# Product vision

[Run the template](../README.md#first-request) · [Current capabilities and gaps](roadmap.md#current-state) · [Delivery order](roadmap.md#delivery-order)

**Imagine sitting down this evening to build a room booking service.** You want to spend your time deciding who can book a room, how to prevent overlapping reservations and when a booking can be cancelled. You already solved sign-in, reliable writes and confirmation emails in your last product. You should be able to use that work again.

That is the goal of this Go and go-zero toolkit. The stories below describe the experience we are building toward. A first working product in an evening is a target to measure. Qualifying a deployment for real traffic takes separate [release evidence](roadmap.md#p4-upgrade-release-and-recover).

## First, invite a colleague

Start with one service. An administrator signs in, invites a colleague and sees the invitation in a local mailbox. Someone outside the team cannot invite people to it. If the administrator loses the reply and tries again, the same invitation comes back.

Here is how the work should divide up.

| What the developer decides | What the toolkit should provide |
| --- | --- |
| Who may invite someone to this team? | Integrate a sign-in provider, identify the caller and check the service’s rule on every attempt, including a retry. |
| What counts as the same invitation? | Save the decision and the change together in PostgreSQL. Handle concurrent attempts and recover the original answer after a lost reply. |
| Who gets the email, in which language and until when? | Schedule the work, render the template, send the email and show the outcome. Include a local mailbox for development. |
| Which other service has information I need? | Supply a typed client, find the service by name and manage the connection, deadline and shutdown. |
| What should happen when a dependency is down? | Apply the chosen failure policy, expose the cause and give the operator a safe way to recover. |

The team configures its environment, including trusted providers, credentials and sender domains. The service owns its data and business decisions. The recurring work of setup, testing, diagnosis and recovery comes with each selected capability.

## One email, two useful designs

**When Invitations owns the email**, save the invitation and a durable River job in the same database transaction. A worker sends the email after commit. If the process stops, the job is still there. This path needs only PostgreSQL for durable work.

**When Notifications owns delivery independently**, Invitations records an event alongside the invitation. This is the [Outbox pattern](../internal/platform/outbox/README.md#service-author-experience). A worker publishes the event to JetStream. Notifications records that it processed the event and queues the email in its own transaction before acknowledging receipt. This [Inbox](../internal/platform/inbox/README.md) keeps redelivery from creating a second mail job.

Both designs use the same mail worker. When someone asks “Where is my invitation?”, the operator should be able to follow that request from the database to the mail provider. If the provider accepted the email and its reply disappeared, the operator needs a way to check the original attempt or see why sending again risks a duplicate.

If a team starts with the first design and later needs the second, it should be able to [add the capability to its edited product](../dev/component.md), review the changes and keep its business logic and migration history.

## The second product is the test

Now build Bookings in a fresh repository. Decide what happens when two people request the last room at the same time. Write the booking rule, define the booking event and change the email content. Keep the same sign-in integration, transaction handling, delivery worker and diagnostics.

Measure the time to the first authorized booking and the first confirmation email. List the technical decisions the developer had to make again. If they had to learn how the broker acknowledges a message or copy a retry loop, we have more work to do. Track time spent obtaining provider access separately.

Then fix a delivery bug. Ten services in one product should use the same implementation, so the fix belongs in one package. Each service can release independently. A second product has its own copy and needs a [reviewed upgrade](decisions/003-distribution.md#distribution-trade-offs) that preserves its edits. Proving that path matters as much as the first successful launch.

## How the repository supports that experience

| Part | Its job |
| --- | --- |
| [Generator](../dev/README.md) | Create a standalone product and connect selected components to new or existing services. Generate the configuration and calls into shared code. |
| [Reusable implementations](../internal/platform/README.md) | Solve recurring problems once. Prefer go-zero, Go and established libraries. Share the coordination they leave to the application. |
| [Reference services](../services/README.md) | Teach harder business decisions using the same components a product receives. Keep the shop’s data, contracts and services out of exports. |
| [Development and operations](development/README.md) | Start selected dependencies, test real effects, build independent images and help operators [diagnose and recover](operations/README.md) after failures. |

Consider the [planned shop checkout](../services/README.md#failure-rehearsal). Suppose the simulated payment provider charges the buyer and the connection drops. The toolkit should persist the attempt, schedule a status check and resume it after a restart. The shop must decide when it is safe to release the reserved item. A timeout alone cannot answer that question.

## How to decide whether a change helps

Ask **what the next service author will have to do twice**. Leaving Outbox out of a product that only needs a local mail job saves that team a broker. Removing the reusable implementation from the toolkit makes the next publisher design delivery again. Generating a complete copy of the retry algorithm in every service makes the first day easy and the first fix expensive.

Choose one recommended way to meet a common need. Use a framework setting if it delivers the promised outcome. Share code when several services would otherwise have to coordinate the same technical steps. Teach business decisions through worked examples. Add an alternative when a concrete use case changes the guarantee.

Use the [criteria for reuse](roadmap.md#when-a-capability-is-ready) to judge the result. A developer should be able to add the capability, observe its effect, understand a failure and take a fix without rebuilding the infrastructure.
