# Delivery roadmap

[Product vision](vision.md) · [Architecture](architecture/README.md) · [Decisions](decisions/README.md) · [Verification](../tests/README.md)

**Goal.** An agent can assemble a backend from tested technical implementations, write the business rules and hand it over for frontend integration and deployment. Use the same components in a single application or across services. Each product owns the source it takes.

## Delivery order

| Priority | Outcome | Status |
| --- | --- | --- |
| [P0](#p0-repair-the-first-development-loop) and [simplification](#simplify-the-existing-template) | Change one example and verify it independently | Source and repository checks are in place. Maintain coverage when changing behavior. |
| [P1](#p1-create-a-protected-resource) | A client can sign in, create and read a protected resource and retry safely | Application examples, delegated RPC, diagnostics and the two-version rollout have local checks. Verify the product's provider and deployment separately. |
| [P2](#p2-deliver-an-email-and-reuse-the-components) | Durable work, reliable event delivery and a replaceable mail integration | Local and event-driven workers share mail delivery and audited recovery. Booking exercises independent adoption. Live provider receipt remains open. |
| [P3](#p3-demonstrate-distributed-patterns) | Focused demonstrations of concurrency, uncertain outcomes and compensation | Notes, Orders, Inventory and Payments cover P3.1–P3.4 individually. P3.5 still needs a restartable compensation exercise across Inventory and Payments. |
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

Use existing callers and checks where possible. If only a fixture was exercised, state which parts of adoption or production use remain unverified.

## P0 Repair the first development loop

Keep the [first edit](../examples/standalone/internal/handler/operation_test.go), [worker recovery](../examples/messaging/integration/worker_recovery_test.go), [readiness](../tests/contract/foundation_test.go) and [Orders replay](../tests/e2e/messaging_test.go) checks with their callers. A broken command should fail the ordinary Go build, including when a documentation change accompanies it.

## Simplify the existing template

Apply the [source ownership decision](decisions/003-distribution.md) to all mechanisms. The template has no backward compatibility requirement. The product owns its consumers, applied SQL, saved decisions and pending work.

### Integration and exit

Use the [copy guide](development/README.md) in a fresh module. Build and test the adopted source. Change a rule, regenerate from the copied contract and [port a fix](development/README.md#port-a-fix). Verify that the application runs without this checkout and that each process links only the integrations it needs, even when the product owns the whole library. Keep synthetic identities and fault controls in [test fixtures](../tests/fixtures/).

Use [ordinary Go packages](decisions/009-repository.md), [standard contract tools](../dev/README.md) and [one Dockerfile](decisions/010-build.md). Verify the release artifacts, data recovery and recipients of the [actual product](operations/release.md) separately.

## P1 Create a protected resource

Use [Invitations](contracts/invitations.md) as a small example of a protected write and read. The product owns account models, membership, invitation validity and business permissions.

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

**P1.8 rollout exercise, verified locally in [`TestInvitationsRollout`](../tests/data.md#durable-invitations).** Runs distinct predecessor (`v1`) and candidate (`v2`) Linux HTTPS binaries against one disposable PostgreSQL 18.7 instance and local issuer: `v1` keeps serving `A` while invalid `v2` trust (expired server certificate, wrong identity CA, wrong database CA) fails closed with zero leaked sessions; valid `v1` + `v2` overlap verifies fresh credentials, shared access to `A` and pool bounds (`<= 4`); `v1` holds `B` at `COMMIT`, drains on `SIGTERM` (`/readyz` 503, `/livez` 200, new writes 503) while `v2` serves `A`, loses the commit reply (`500 outcome_unknown`), and `v2` recovers exact `B` with `op_ref` and `op_outcome` correlated in the same log event; pre-commit failure on `v1` leaves zero rows before `v2` creates one `C` and a policy-expanded `D` (`guest+rollout@example.test`); revocation blocks both reads and replays; compatible rollback serves and replays `A`, `B`, `C` on `v1` while `v1` refuses replay of `D` with `403` under its own policy until a compatible `v2` replays `D` without a second write or manual receipt edit; a separate format-boundary check verifies `v1` fails closed on `response_version=2` until forward repair on `v2`. Real-database collector outage resilience is verified separately in [`TestInvitations/faults/collectorOutage`](../tests/data.md#durable-invitations). Live collector navigation, real ingress/load-balancer draining, provider key rotation and multi-replica failover remain deployment-environment checks.

### P1.5 local verification

Exercise browser login, logout across clients, key overlap, issuer outage and retirement with [Keycloak and Chrome](../tests/authentication/keycloak/README.md). Check the product's actual realm, TLS and ingress, key rotation, backup restore and rollback separately. Authenticating an RPC peer alone cannot establish delegation on behalf of a user.

## P2 Deliver an email and reuse the components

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

| Task | Minimal scenario | What to observe |
| --- | --- | --- |
| **P3.1 Cache-aside** | Delay a fill and interrupt an optional [display cache](../internal/platform/redis/display/README.md) wired in [Notes](../examples/notes/internal/notes/display.go). | Staleness and fallback traffic stay bounded. A stale cached revision cannot authorize a protected write (`TestCache`, `internal/platform/redis/display`). |
| **P3.2 Idempotent transition** | Race [draft cancellation](../examples/messaging/orders/README.md) against expiry and retry after losing a response. | [One transition wins](../examples/messaging/orders/integration/handler/cancel_race_test.go). An authorized retry with the winning key recovers the saved decision. |
| **P3.3 Reservation** | Race two requests for one unit, confirm or release, and repeat a release in [Inventory](../examples/inventory/README.md). | [Concurrent requests](../examples/inventory/integration/reservation_test.go), [commit-loss recovery](../examples/inventory/integration/faults_test.go) and [independent adoption](../tests/adoption/inventory_adoption_test.go) exercise stock conservation. A late release cannot undo confirmation. |
| **P3.4 Reconciliation** | Simulate a payment accepted before the reply disappears in [Payments](../examples/payments/README.md). | [Resume inquiry](../examples/payments/integration/payment_reconciliation_test.go) under the original identity. One logical payment can use each reservation. A timeout produces no terminal fact. Verify real gateway semantics separately. |
| **P3.5 Saga** | Confirm a reservation on verified success, hold it while payment is unresolved and exercise [compensation](patterns/research/saga-choreography.md) after a definitive decline. | Interrupt compensation and resume it after restart. Observe one release. Check the successful path as a control. |

**Exit.** A runnable check detects a broken implementation of each promise. Reuse an existing fixture whenever it already demonstrates that result.

## P4 Prepare the backend for handoff

The [backend handoff](decisions/007-release.md) ends at the running server contract and application artifacts. A separate infrastructure repository owns deployment and operation.

| Task | Backend deliverable | Acceptance |
| --- | --- | --- |
| **P4.1 Independent adoption** | A product that owns the whole library or a selected subset and shares fixes across its callers. | Build, test and run the chosen product without the template checkout, a custom assembly command or a template release. |
| **P4.2 Schema and data** | Migration inputs, grants, verification queries and recovery guidance. | Rehearse a populated change and interruption. Identify safe rollback and forward repair using real product obligations. |
| **P4.3 Trust and providers** | Required inputs for identity, discovery, certificates and mail. | Exercise missing and incorrect inputs. Identify checks still requiring a configured environment or an approved account. |
| **P4.4 Operations** | Diagnostic signals, application dashboards, alert rules and instructions for retry or escalation. | An operator can locate a dependency failure, uncertain result or stalled job and determine the next safe action. |
| **P4.5 Artifact handoff** | Buildable images, configuration, client contracts, health checks and shutdown behavior. | Exercise the actual image. Record operating limits, unresolved dependencies and evidence required for deployment. |

**Exit.** An agent can hand the working backend to frontend and infrastructure owners. Measure elapsed time from brief to handoff. Report repeated infrastructure work, business logic and external setup delays separately. Verify production claims in the actual environment.

## Maintenance and experiments

Keep independent maintenance work scoped to a concrete failure. Reproduce failures on the exact revision and verify the proposed correction. Compare the full client and server path before replacing zrpc. Additional providers, orchestration, CDC or stronger recovery promises need an identified consumer or failure.

Use the [pattern catalog](patterns/README.md) to pick an example and the [verification plan](../tests/README.md) to choose the layer that can observe the effect.
