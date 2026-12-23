# Delivery roadmap

[Product vision](vision.md) · [Platform transition tasks](roadmap/platform-transition.md) · [Architecture](architecture/README.md) · [Decisions](decisions/README.md) · [Verification](../tests/README.md)

**Goal.** Give an agent a product brief and a library of working server components. The agent should be able to write the business rules, connect the components and hand over a backend ready for frontend integration and deployment. The product [owns the whole library or selected packages](decisions/003-distribution.md) and can share one implementation across services.

## Delivery order

**Start with the [local mail worker](roadmap/platform-transition.md#m1-share-the-local-mail-worker).** Booking and Invitations share the provider setup, startup checks, queue and shutdown policy. Verify that each product can use the same assembly with its own recipient rules.

Compare the [appointment service baseline](roadmap/platform-transition.md#stage-0-record-the-baseline-and-reconcile-existing-work) with a product using the shared worker. Continue the [River startup and middleware checks](roadmap/platform-transition.md#d2-preserve-interruption-during-startup) and [P4](#p4-prepare-the-backend-for-handoff) adoption work in parallel. Use the Saga example when separate services own payment and stock.

### Platform transition

The stages below group implementation work. The P0–P4 sections track what a product can do. Use the [first wave and dependencies](roadmap/platform-transition.md#first-wave-and-dependencies) to start independent changes in parallel. Each task describes the affected callers, the work they should be able to stop doing and the checks that demonstrate the result.

| Stage and priority | What changes for the next service | Evidence to close the stage |
| --- | --- | --- |
| [0 · Start now](roadmap/platform-transition.md#stage-0-record-the-baseline-and-reconcile-existing-work) | Establish the work needed for a fresh product. Reconcile existing library, testing and Saga changes. | A reproducible baseline and a decision on each outstanding change against the current tree. |
| [1 · Fix now](roadmap/platform-transition.md#stage-1-repair-observable-failures) | D1–D4 cover first-attempt evidence, startup cancellation, mail data integrity and RPC refusal during drain. | Each reproduced failure has a passing control and a regression check at the boundary that observes it. |
| [2 · First shared implementation](roadmap/platform-transition.md#stage-2-share-worker-startup-and-recovery) | M1–M5 remove repeated mail startup, recovery and job handling decisions. | Both products run the same worker assembly. Operator commands retain independent lifecycles and safe outcomes. |
| [3 · In parallel](roadmap/platform-transition.md#stage-3-transport-and-identity) | T1–T3 share trust setup and evaluate direct gRPC against the full client and server path. | The selected transport preserves access, readiness, deadlines, tracing and shutdown. Retain zrpc if the replacement falls short. |
| [4 · After pgx integration](roadmap/platform-transition.md#stage-4-database-operations-and-replay) | B1–B2 clarify who owns the connection, transaction outcome and replay. | The same request survives contention and a lost commit reply without duplicating an effect or bypassing access checks. |
| [5 · Recovery and compensation](roadmap/platform-transition.md#stage-5-delivery-recovery-and-compensation) | S1–S3 connect recovery to actual business obligations. Compare the Saga subscriber with the existing mail and audit consumers. | A missed delivery has an owner and a safe next action. Verified payment, decline and uncertainty preserve the correct reservation. |
| [6 · Conditional](roadmap/platform-transition.md#stage-6-external-provider-clients) | V1 compares common HTTP mechanics across mail and payments. | Provider-specific recovery remains correct after a lost reply. Keep separate adapters if sharing hides the decision. |
| [7 · Start adoption now, finish at handoff](roadmap/platform-transition.md#stage-7-independent-adoption-and-handoff) | A1–A2 repeat the product exercise with both adoption paths and port one fix. | The product runs independently. The final comparison identifies technical decisions removed, work left to the application and outstanding deployment checks. |

### Product capabilities

Status describes what is available in this repository. An experimental implementation or a passing local scenario establishes only the behavior it exercised.

| Milestone | Outcome | Status |
| --- | --- | --- |
| [P0](#p0-repair-the-first-development-loop) and [simplification](#simplify-the-existing-template) | Change one example and verify it independently | Source and repository checks are in place. Maintain coverage when changing behavior. |
| [P1](#p1-create-a-protected-resource) | A client can sign in, create and read a protected resource and retry safely | Application examples, delegated RPC, diagnostics and the two-version rollout have local checks. Verify the product's provider and deployment separately. |
| [P2](#p2-deliver-an-email-and-reuse-the-components) | Durable work, reliable event delivery and a replaceable mail integration | Local and event-driven workers share mail delivery and audited recovery. Booking exercises independent adoption. Live provider receipt remains open. |
| [P3](#p3-demonstrate-distributed-patterns) | Focused demonstrations of concurrency, uncertain outcomes and compensation | Notes, Orders, Inventory and Payments cover P3.1–P3.4. The [P3.5 Saga](../examples/inventory/integration/saga_test.go) exercises recovery across Payments and Inventory with a local payment simulator. |
| [P4](#p4-prepare-the-backend-for-handoff) | A tested, buildable backend with its operating contract | Define the handoff per product and verify it with the infrastructure owner. |

## Current state

* [Standalone](../examples/standalone/) and [RPC](../examples/rpc/) supply HTTP and unary contracts. [Repository checks](../.github/workflows/README.md) include source builds and a separate representative image smoke.
* [Notes](../examples/notes/) and [data checks](../tests/data.md) exercise PostgreSQL, concurrent edits, schema changes and the reusable [display cache-aside package](../internal/platform/redis/display/README.md) (including DNS/IP TLS, cache-less `cache_bypass` mode, late-fill expiry, stale-revision write rejection, outage shedding and recovery).
* [Invitations](../examples/invitations/README.md) verifies Bearer access, commits one authorized decision and [checks access again on replay](../tests/authorization.md). [Delegation](../internal/platform/delegation/README.md) adds RFC 8693 token exchange and mTLS peer-to-client RPC verification across [Invitations RPC](../examples/invitations/rpc/README.md) and [Booking RPC](../examples/booking/rpc/README.md). [Independent adoption](../tests/adoption/invitations_adoption_test.go) covers the base, local job, publication, [event-driven mail](../tests/adoption/event_mail_adoption_test.go) and [delegation](../tests/adoption/delegation_adoption_test.go) choices.
* [Identity](../internal/platform/identity/README.md) supports API tokens and browser sign-in. [Browser confirmation](../examples/browser-confirm/) and [Booking](../examples/booking/) have their own business rules. [Keycloak and Chrome](../tests/authentication/keycloak/README.md) require a separate run.
* [Messaging](architecture/messaging/qualification.md) includes local jobs, publication, redelivery and recovery exercises. Service owners supply [business decisions, registrations and grants](architecture/messaging/product.md). [Promotion remains on hold](../tests/messaging-release.md).
* [Payments](../examples/payments/README.md) demonstrates P3.4 unknown-outcome reconciliation across an API, River worker, audited recovery command and disposable PostgreSQL simulator ([integration checks](../examples/payments/integration/payment_reconciliation_test.go)). Live gateway semantics remain separate checks.

Evidence applies to the revision and environment tested. Local checks, hosted CI and a verified deployment have different scopes.

## When a capability is ready

Judge [reuse in the next service](vision.md#design-for-the-next-service) alongside the behavior checks.

1. **Find and adopt.** From the guide, a new agent can locate the source, dependencies, configuration and working example. The agent can [take the library whole or select packages](decisions/003-distribution.md) and identify what the product supplies and which pieces are test-only.
2. **Verify the effect.** A real request or job exercises the implementation the product takes. Check the caller’s result and the actual effect. A representative failure is diagnosable and has a safe next action. A positive control still succeeds.
3. **Change the business rule.** A second use keeps the same technical mechanism without introducing unrelated infrastructure. Identify any repeated technical decisions and explain why they remain with the caller.
4. **Locate the fix.** A correction to shared behavior has one implementation within the product. Verify it through the affected callers. Independent products can port it selectively.

Use existing callers and checks where possible. If only a fixture was exercised, state which parts of adoption or production use remain unverified. Close a transition task when its named callers use the chosen path and the relevant failure and success cases pass on the combined revision. For a conditional change, record the comparison and the reason to adopt or retain the existing implementation.

## P0 Repair the first development loop

Keep the [first edit](../examples/standalone/internal/handler/operation_test.go), [worker recovery](../examples/messaging/integration/worker_recovery_test.go), [readiness](../tests/contract/foundation_test.go) and [Orders replay](../tests/e2e/messaging_test.go) checks with their callers. A broken command should fail the ordinary Go build, including when a documentation change accompanies it.

## Simplify the existing template

Apply the [source ownership decision](decisions/003-distribution.md) to all mechanisms. The template has no backward compatibility requirement. The product owns its consumers, applied SQL, saved decisions and pending work.

### Integration and exit

Use the [copy guide](development/README.md) in a fresh module. Build and test the adopted source. Change a rule, regenerate from the copied contract and [port a fix](development/README.md#port-a-fix). Verify that the application runs without this checkout and that each process links only the integrations it needs, even when the product owns the whole library. Keep synthetic identities and fault controls in [test fixtures](../tests/fixtures/).

Use [ordinary Go packages](decisions/009-repository.md), [standard contract tools](../dev/README.md) and [one Dockerfile](decisions/010-build.md). Verify the release artifacts, data recovery and recipients of the [actual product](operations/release.md) separately.

## P1 Create a protected resource

Use [Invitations](contracts/invitations.md) as a small example of a protected write and read. The product owns account models, membership, invitation validity and business permissions.

**Next priorities.** Preserve [startup and drain outcomes](roadmap/platform-transition.md#stage-1-repair-observable-failures) before changing the [transport](roadmap/platform-transition.md#stage-3-transport-and-identity). Compare [database operations and replay](roadmap/platform-transition.md#stage-4-database-operations-and-replay) through existing callers. The table below defines the behavior those changes must keep.

P1.1 has a [locally exercised runtime](../tests/foundation.md#protected-runtime) and [operating contract](operations/README.md#protected-service-runtime). The [Invitations example](../examples/invitations/) combines restricted grants, a separate migration command, restart and authorized replay. [Notes](../tests/data.md#schema-upgrade-rehearsal) exercises populated expansion and interruption.

| Task | Technical work | Acceptance |
| --- | --- | --- |
| **P1.1 Service runtime** | [Settings, listeners and transport trust](decisions/foundation.md), operation checks, drain and [handoff](operations/README.md#protected-service-runtime). | Start with valid settings, reject missing required trust, restart without losing accepted state and run an independent API without store credentials. |
| **P1.2 PostgreSQL** | Connect a pool to an edited API using shared setup, native pgx transactions, product SQL, [migrations and grants](decisions/011-postgres.md). | Verify a write after restart, role isolation and recovery from an incomplete migration. Repeat without an installer or unrelated code changes. |
| **P1.3 HTTP contracts** | Define client requests and [public errors](contracts/foundation.md). Prefer native binding. Bound JSON writes and separate upload, execution and dependency failures. | Read by ID without a body. Invalid writes cause no mutation. Check 405 and Allow on parameterized routes. Preserve the operation test when regenerating bindings. |
| **P1.4 Service clients** | [Named unary clients](architecture/service-clients/README.md) and a [two-operation example](../examples/rpc/README.md). | [Exercise](../tests/foundation.md#named-service-clients) address changes, separate outages, cancellation and drain. Verify product images with their actual peers. |
| **P1.5 Authentication** | Choose one application sign-in flow and provider under [ADR 004](decisions/004-contracts.md). Specify who owns enrollment when offered, account mapping, renewal and logout. | Exercise sign-in and a protected request. Reject an ID token as API access, expired credentials and the wrong issuer or audience. Verify logout, rotation and provider outage. A developer login command is outside scope. |
| **P1.6 Authorization** | [Local and two-process checks](../tests/authorization.md) cover action, object, method and delegated RPC permissions (`delegation` + `peer`), P1.7 replay, second consumer ([Booking RPC](../examples/booking/rpc/README.md)) and [Keycloak 26.8.3 token exchange](../tests/authentication/keycloak/README.md). Product realm, TLS and rotation checks stay per deployment. | An administrator can invite a member directly or through a delegated service call. An outsider, wrong audience, mismatched peer or unauthorized service cannot. After revocation a retry discloses no stored result. |
| **P1.7 Transaction and replay** | Commit the winning decision and [replay result](../internal/platform/idempotency/README.md) together. The product defines intent equality and uniqueness. | Race equal and conflicting requests. Lose a commit reply and retry on another instance. Recover one authorized outcome without repeating the write or unnecessary business lookup. |
| **P1.8 Diagnostics** | Correlate safe signals across access checks, calls, database work and replay (`op_ref`, `op_outcome`, direct OTel spans/metrics, allowlisting logs and opt-in TLS 1.3 OTLP/HTTP export). Respect [ADR 006](decisions/006-observability.md). | Distinguish refusal, slow write, peer failure and a committed result after a lost reply. Verify redaction on error paths. A collector outage cannot decide a transaction. |

**Exit.** The server handles the protected operation and a second use of its technical mechanisms. The frontend team has a concrete API contract. Record provider checks that remain open.

**P1.8 local evidence.** [`TestInvitationsRollout`](../tests/data.md#durable-invitations) checks two HTTPS binaries against one database. It covers invalid trust, pool limits during overlap, drain during COMMIT, recovery of a lost reply on the other instance, revocation and the boundary between safe rollback and forward repair. [Collector outage](../tests/data.md#durable-invitations) has a separate local check. Live collector navigation, ingress drain, provider key rotation and multi-replica failover require deployment evidence.

### P1.5 local verification

Exercise browser login, logout across clients, key overlap, issuer outage and retirement with [Keycloak and Chrome](../tests/authentication/keycloak/README.md). Check the product's actual realm, TLS and ingress, key rotation, backup restore and rollback separately. Authenticating an RPC peer alone cannot establish delegation on behalf of a user.

## P2 Deliver an email and reuse the components

**Next priorities.** Share [worker startup and recovery](roadmap/platform-transition.md#stage-2-share-worker-startup-and-recovery) across local applications. For a required cross-service email, [follow the obligation through exhausted delivery](roadmap/platform-transition.md#s1-account-for-the-last-delivery-attempt). A local mail job remains a complete choice when one service owns the data and the send decision.

The [Invitations local job](../examples/invitations/jobs/README.md), [event-driven mail service](../examples/invitations/events/mail/README.md) and [Booking extension](../examples/booking/jobs/README.md) share River, the Resend adapter and [mail recovery](../internal/platform/mail/recover/README.md). Local tests use a disposable HTTPS mail provider. The [event recovery test](../examples/invitations/integration/inbox_mail_boundary_test.go) checks the real subscriber against the mail database. [Booking adoption](../tests/adoption/booking_delivery_test.go) builds a standalone product and adds Jobs to its existing module. Live provider acceptance and actual receipt remain separate checks.

| Task | Technical work | Acceptance |
| --- | --- | --- |
| **P2.1 Durable jobs** | Provide [River](../internal/platform/jobs/README.md) registration, scheduling, bounded retries, shutdown and recovery. | Rolled-back work never runs. Committed work survives process loss. Verify that obsolete work is skipped according to the product rule. |
| **P2.2 Mail** | Implement one provider integration with a stable send reference, sender configuration and text and HTML templates. Isolate provider-specific calls and outcomes. | Verify provider acceptance and receipt at an approved test address. Distinguish refusal from a lost reply. Reconcile when possible and surface uncertainty otherwise. |
| **P2.3 Outbox** | Use [transactional enqueue](../internal/platform/outbox/README.md) and a shared relay. Preserve identity, payload, authorized destination and recovery evidence. | Failed enqueue rolls back the write. A broker outage leaves the obligation recoverable. Retry a lost acknowledgement with the original identity. |
| **P2.4 Inbox** | Commit the [receipt](../internal/platform/inbox/README.md), local effect and required follow-up before acknowledgement. | Interrupt processing around commit. Redelivery creates one mail job. Conflicting content under the same ID is isolated. |
| **P2.5 Recovery** | Expose overdue work, exhausted attempts, quarantine and safe operator actions. | Interrupt delivery and recovery. Verify that unresolved work remains visible and retries cannot silently repeat an already known effect. |
| **P2.6 Second use** | Bring the selected source into an independent booking example. Change the business rule and message. | A second application can send a confirmation without reimplementing retries. An agent can port a selected fix without synchronizing products. |

**Exit.** Inspect stored work, the caller’s result and provider evidence. A disposable mailbox verifies rendering. One durable job cannot guarantee exactly one external delivery. Keep private details out of shared events and diagnostic output.

## P3 Demonstrate distributed patterns

Use focused integration tests first. Add only the business steps needed to expose the failure. The [purchase scenarios](patterns/README.md) are examples, with no requirement to build a shop, gateway or separate service per row.

The [P3.5 acceptance scenarios](roadmap/platform-transition.md#s3-complete-the-inventory-and-payments-saga) join Inventory and Payments through durable events. Inventory owns stock and Payments owns the monetary outcome. A common subscriber runner and a new RPC transport are independent decisions.

| Task | Minimal scenario | What to observe |
| --- | --- | --- |
| **P3.1 Cache-aside** | Delay a fill and interrupt an optional [display cache](../internal/platform/redis/display/README.md) wired in [Notes](../examples/notes/internal/notes/display.go). | Staleness and fallback traffic stay bounded. A stale cached revision cannot authorize a protected write (`TestCache`, `internal/platform/redis/display`). |
| **P3.2 Idempotent transition** | Race [draft cancellation](../examples/messaging/orders/README.md) against expiry and retry after losing a response. | [One transition wins](../examples/messaging/orders/integration/handler/cancel_race_test.go). An authorized retry with the winning key recovers the saved decision. |
| **P3.3 Reservation** | Race two requests for one unit, confirm or release, and repeat a release in [Inventory](../examples/inventory/README.md). | [Concurrent requests](../examples/inventory/integration/reservation_test.go), [commit-loss recovery](../examples/inventory/integration/faults_test.go) and [independent adoption](../tests/adoption/inventory_adoption_test.go) exercise stock conservation. A late release cannot undo confirmation. |
| **P3.4 Reconciliation** | Simulate a payment accepted before the reply disappears in [Payments](../examples/payments/README.md). | [Resume inquiry](../examples/payments/integration/payment_reconciliation_test.go) under the original identity. One logical payment can use each reservation. A timeout produces no terminal fact. Verify real gateway semantics separately. |
| **P3.5 Saga** | Confirm a reservation on verified success, hold it while payment is unresolved and exercise [compensation](patterns/research/saga-choreography.md) after a definitive decline. | [Restart, redelivery and reconciliation](../examples/inventory/integration/saga_test.go) preserve stock. [Independent adoption](../tests/adoption/saga_adoption_test.go) applies both event migration bundles. |

**Exit.** A runnable check detects a broken implementation of each promise. Reuse an existing fixture whenever it already demonstrates that result.

## P4 Prepare the backend for handoff

The [backend handoff](decisions/007-release.md) ends at the running server contract and application artifacts. A separate infrastructure repository owns deployment and operation.

**Start now.** Capture the [baseline](roadmap/platform-transition.md#stage-0-record-the-baseline-and-reconcile-existing-work) before extraction. Verify [independent adoption](roadmap/platform-transition.md#stage-7-independent-adoption-and-handoff) as components change. Complete the remaining checks for the capabilities the product actually uses. A release that depends on a required external effect needs its recovery path and provider evidence.

| Task | Backend deliverable | Acceptance |
| --- | --- | --- |
| **P4.1 Independent adoption** | A product that owns the whole library or a selected subset and shares fixes across its callers. | Build, test and run the chosen product without the template checkout, a custom assembly command or a template release. |
| **P4.2 Schema and data** | Migration inputs, grants, verification queries and recovery guidance. | Rehearse a populated change and interruption. Identify safe rollback and forward repair using real product obligations. |
| **P4.3 Trust and providers** | Required inputs for identity, discovery, certificates and mail. | Exercise missing and incorrect inputs. Identify checks still requiring a configured environment or an approved account. |
| **P4.4 Operations** | Diagnostic signals, application dashboards, alert rules and instructions for retry or escalation. | An operator can locate a dependency failure, uncertain result or stalled job and determine the next safe action. |
| **P4.5 Artifact handoff** | Buildable images, configuration, client contracts, health checks and shutdown behavior. | Exercise the actual image. Record operating limits, unresolved dependencies and evidence required for deployment. |

**Exit.** An agent can hand the working backend to frontend and infrastructure owners. Measure elapsed time from brief to handoff. Report repeated infrastructure work, business logic and external setup delays separately. Verify production claims in the actual environment.

## Maintenance and experiments

Reproduce failures on the exact revision and verify the proposed correction. Keep [conditional decisions](roadmap/platform-transition.md#decisions-to-revisit) tied to a real caller or failure. Additional providers, orchestration, CDC or stronger recovery promises need an identified consumer or failure.

Use the [pattern catalog](patterns/README.md) to pick an example and the [verification plan](../tests/README.md) to choose the layer that can observe the effect.
