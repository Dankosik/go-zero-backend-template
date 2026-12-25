# Delivery roadmap

[Product vision](vision.md) · [Architecture](architecture/README.md) · [Decisions](decisions/README.md) · [Verification](../tests/README.md)

**Goal.** Give an agent a brief and working server components to write business rules and hand over a backend ready for frontend and deployment; products [own the library or selected packages](decisions/003-distribution.md).

## Delivery order

P0–P3 components, examples and adoption checks are implemented locally. Open work: live mail-provider receipt (P2), external [A2 appointment benchmark](#appointment-service-adoption-exercise-a2) and per-product P4 handoff verification.

| Milestone | Outcome | Status |
| --- | --- | --- |
| [P0](#p0-repair-the-first-development-loop) & [simplification](#simplify-the-existing-template) | Edit/verify one example independently | Checks in place; maintain on changes. |
| [P1](#p1-create-a-protected-resource) | Sign in, write/read protected resource, safe retry | Examples, delegated RPC, diagnostics, rollout verified locally; check provider/deployment per product. |
| [P2](#p2-deliver-an-email-and-reuse-the-components) | Durable jobs, reliable events, replaceable mail | Shared delivery/recovery across local and event workers; Booking adoption verified. Live receipt open. |
| [P3](#p3-demonstrate-distributed-patterns) | Concurrency, uncertainty, compensation demos | Notes, Orders, Inventory, Payments cover P3.1–P3.4; [P3.5 Saga](../examples/inventory/integration/saga_test.go) uses local simulator. |
| [P4](#p4-prepare-the-backend-for-handoff) | Tested, buildable backend and operating contract | Run [A2](#appointment-service-adoption-exercise-a2) and verify handoff with infrastructure owner. |

## Current state

* [Standalone](../examples/standalone/) and [RPC](../examples/rpc/) provide HTTP and native gRPC unary contracts; [CI](../.github/workflows/README.md) runs source builds and separate representative image smoke.
* [Notes](../examples/notes/) and [data checks](../tests/data.md) cover PostgreSQL, concurrent edits, schema upgrades and [display cache-aside](../internal/platform/redis/display/README.md) (DNS/IP TLS, `cache_bypass`, late-fill expiry, stale-revision write rejection, outage shedding/recovery).
* [Invitations](../examples/invitations/README.md) covers Bearer access, atomic commit and [replay re-authorization](../tests/authorization.md); [Delegation](../internal/platform/delegation/README.md) adds RFC 8693 token exchange and mTLS RPC across [Invitations RPC](../examples/invitations/rpc/README.md) and [Booking RPC](../examples/booking/rpc/README.md). [Adoption](../tests/adoption/invitations_adoption_test.go) covers base, jobs, publication, [event mail](../tests/adoption/event_mail_adoption_test.go) and [delegation](../tests/adoption/delegation_adoption_test.go).
* [Identity](../internal/platform/identity/README.md) handles API tokens and browser login; [Browser confirmation](../examples/browser-confirm/) and [Booking](../examples/booking/) (read-only browser site) own business rules; [Keycloak/Chrome](../tests/authentication/keycloak/README.md) run separately.
* [Messaging](architecture/messaging/qualification.md) covers local jobs, shared Outbox relay/Inbox subscriber lifecycles, publication, redelivery and recovery; owners supply [rules, registrations and grants](architecture/messaging/README.md#check-the-command-boundary). [Promotion stays on hold](../tests/messaging-release.md).
* [Payments](../examples/payments/README.md) covers P3.4 reconciliation (API, River worker, audited recovery, shared provider HTTP transport, disposable simulator; [tests](../examples/payments/integration/payment_reconciliation_test.go)); live gateway semantics stay separate.

**Evidence scope.** Local, fixture and CI runs prove only the tested revision and environment; live providers, ingress, key rotation, multi-replica failover and backups require deployment verification.

## When a capability is ready

Judge [next-service reuse](vision.md#design-for-the-next-service) alongside behavior checks:

1. **Find and adopt.** Guide directs an agent to source, deps, config and caller, [copying all or selected packages](decisions/003-distribution.md) and separating product inputs from test fixtures.
2. **Verify effect.** Real request/job runs adopted code, checking output, durable effect, diagnosable failure with safe next action and positive control.
3. **Change rule.** Second consumer reuses the mechanism without unrelated infrastructure; explain technical choices kept local.
4. **Locate fix.** Shared fix has one owner in the product, verified via callers and selectively portable elsewhere.

Reuse existing callers/checks, state unverified boundaries and record conditional trade-offs.

## P0 Repair the first development loop

Keep [first edit](../examples/standalone/internal/handler/operation_test.go), [worker recovery](../examples/messaging/integration/worker_recovery_test.go), [readiness](../tests/contract/foundation_test.go) and [Orders replay](../tests/e2e/messaging_test.go) with callers; broken commands must fail Go builds even alongside doc edits.

## Simplify the existing template

Apply [ADR 003](decisions/003-distribution.md): no template compatibility; products own consumers, applied SQL, saved decisions and pending work.

### Integration and exit

Follow the [copy guide](development/README.md) in a fresh module: build, test, change a rule, regenerate and [port a fix](development/README.md#port-a-fix). Run outside this checkout; binaries link only needed integrations even with a full copy. Keep synthetic identities/faults in [fixtures](../tests/fixtures/). Use [ordinary Go packages](decisions/009-repository.md), [standard tools](../dev/README.md) and [one Dockerfile](decisions/010-build.md); verify [release artifacts](operations/release.md) separately.

## P1 Create a protected resource

[Invitations](contracts/invitations.md) models a protected write/read; products own accounts, membership, validity and permissions. P1.1 has a [local runtime](../tests/foundation.md#protected-runtime) and [operating contract](operations/README.md#protected-service-runtime); [Invitations](../examples/invitations/) exercises restricted grants, separate migrations, restart and replay; [Notes](../tests/data.md#schema-upgrade-rehearsal) covers populated upgrades and interruption.

| Task | Technical work | Acceptance |
| --- | --- | --- |
| **P1.1 Runtime** | [Settings, listeners, trust](decisions/foundation.md), probes, drain, [handoff](operations/README.md#protected-service-runtime). | Valid start, reject missing trust, survive restart, run API without store creds. |
| **P1.2 PostgreSQL** | Shared pool, native `pgx` tx, product SQL, [migrations/grants](decisions/011-postgres.md). | Write survives restart; role isolation; recover incomplete migration without installer/unrelated edits. |
| **P1.3 HTTP** | Requests, [public errors](contracts/foundation.md), native binding, bounded JSON, separated upload/exec/dependency failures. | Body-less GET by ID; invalid writes never mutate; `405`/`Allow` on param routes; regeneration keeps operation tests. |
| **P1.4 Clients** | [Named unary clients](architecture/service-clients/README.md), [RPC example](../examples/rpc/README.md). | [Exercise](../tests/foundation.md#named-service-clients) address changes, isolated outages, cancellation, drain; verify images with peers. |
| **P1.5 AuthN** | One sign-in flow/provider ([ADR 004](decisions/004-contracts.md)); define enrollment, mapping, renewal, logout owners. | Sign-in/protected call pass; reject ID token as API access, expiry, wrong issuer/audience; verify logout/rotation/outage. No dev CLI. |
| **P1.6 AuthZ** | [Checks](../tests/authorization.md): action, object, method, delegated RPC (`delegation`+`peer`), P1.7 replay, [Booking RPC](../examples/booking/rpc/README.md), [Keycloak 26.8.3 token exchange](../tests/authentication/keycloak/README.md). | Admin invites directly or via delegated RPC; outsider, wrong audience, mismatched peer or unauthorized service refused; revoked caller gets no replay. |
| **P1.7 Replay** | Atomic decision + [replay](../internal/platform/idempotency/README.md); product defines intent equality/uniqueness. | Race equal/conflicting calls; recover lost commit reply on peer instance without duplicate write or extra lookup. |
| **P1.8 Diagnostics** | `op_ref`, `op_outcome`, OTel spans/metrics, allowlisted logs, opt-in TLS 1.3 OTLP/HTTP ([ADR 006](decisions/006-observability.md)). | Separate refusal, slow write, peer failure, committed-lost-reply; verify error redaction; collector outage never decides a tx. |

**Exit.** Protected operation and second consumer work; frontend has contract; open provider checks recorded.

**P1.8 local evidence.** [`TestInvitationsRollout`](../tests/data.md#durable-invitations) runs two HTTPS binaries on one DB (invalid trust, overlap pool limits, drain during `COMMIT`, cross-instance lost-reply recovery, revocation, rollback vs forward repair) plus separate [collector-outage check](../tests/data.md#durable-invitations). Live collector navigation, ingress drain, rotation and multi-replica failover stay per deployment.

### P1.5 local verification

Run [Keycloak and Chrome](../tests/authentication/keycloak/README.md) for browser login, cross-client logout, key overlap, issuer outage and retirement; verify real realm, TLS/ingress, rotation, restore and rollback separately. Authenticating an RPC peer never proves user delegation.

## P2 Deliver an email and reuse the components

[Invitations jobs](../examples/invitations/jobs/README.md), [event mail](../examples/invitations/events/mail/README.md) and [Booking jobs](../examples/booking/jobs/README.md) share River, Resend adapter, worker assembly and [mail recovery](../internal/platform/mail/recover/README.md) against a disposable HTTPS fixture. [Event recovery](../examples/invitations/integration/event_mail_recovery_test.go) tests the real subscriber against the mail DB; [Booking adoption](../tests/adoption/booking_delivery_test.go) adds Jobs to an independent module. Live provider acceptance/receipt remain open.

| Task | Technical work | Acceptance |
| --- | --- | --- |
| **P2.1 Jobs** | [River](../internal/platform/jobs/README.md) registration, scheduling, bounded retries, shutdown, recovery. | Rolled-back work never runs; committed work survives restarts; obsolete work skips per rule. |
| **P2.2 Mail** | Isolated provider adapter: stable send ref, sender config, text/HTML templates. | Verify acceptance/receipt at approved test address; separate refusal from lost reply; reconcile or surface uncertainty. |
| **P2.3 Outbox** | [Transactional enqueue](../internal/platform/outbox/README.md) and shared relay preserving ID, payload, destination, evidence. | Failed enqueue rolls back write; broker outage recoverable; lost ACK retries with original ID. |
| **P2.4 Inbox** | Commit [receipt](../internal/platform/inbox/README.md), local effect and follow-up before ACK. | Interrupt around commit; redelivery creates one mail job; conflicting content under one ID quarantined. |
| **P2.5 Recovery** | Overdue work, exhausted attempts, quarantine, safe operator actions. | Interrupt delivery/recovery; unresolved work stays visible; retries never silently repeat known effects. |
| **P2.6 Second use** | Copy selected source into Booking with distinct rules/message. | Send confirmations without reimplementing retries; port fixes selectively without syncing products. |

**Exit.** Inspect stored work, caller result and provider evidence; disposable mailbox verifies rendering. One durable job never guarantees exactly-once external delivery; omit private details from events and diagnostics.

## P3 Demonstrate distributed patterns

Use focused integration tests with minimal domain steps; [purchase scenarios](patterns/README.md) are examples, not a shop/gateway/service-per-row mandate.

| Task | Minimal scenario | What to observe |
| --- | --- | --- |
| **P3.1 Cache-aside** | Delay fill and interrupt [display cache](../internal/platform/redis/display/README.md) in [Notes](../examples/notes/internal/notes/display.go). | Bounded staleness/fallback; stale cache never authorizes writes (`TestCache`, `internal/platform/redis/display`). |
| **P3.2 Idempotent transition** | Race [draft cancel](../examples/messaging/orders/README.md) vs expiry; retry lost reply. | [One transition wins](../examples/messaging/orders/integration/handler/cancel_race_test.go); authorized winning-key retry recovers decision. |
| **P3.3 Reservation** | Race two calls for one unit, confirm/release, repeat release in [Inventory](../examples/inventory/README.md). | [Contention](../examples/inventory/integration/reservation_test.go), [commit-loss](../examples/inventory/integration/faults_test.go), [adoption](../tests/adoption/inventory_adoption_test.go) conserve stock; late release cannot undo confirmation. |
| **P3.4 Reconciliation** | Simulate accepted payment with lost reply in [Payments](../examples/payments/README.md). | [Resume inquiry](../examples/payments/integration/payment_reconciliation_test.go) under original ID; one payment per reservation; timeout yields no terminal fact. Check live gateway separately. |
| **P3.5 Saga** | Confirm on verified payment, hold on uncertainty, [compensate](patterns/research/saga-choreography.md) on decline. | [Restart, redelivery, reconciliation](../examples/inventory/integration/saga_test.go) conserve stock; [adoption](../tests/adoption/saga_adoption_test.go) applies both migration bundles. |

**Exit.** Runnable check catches regressions per promise; reuse fixtures where sufficient.

## P4 Prepare the backend for handoff

[Backend handoff](decisions/007-release.md) ends at the running server contract and app artifacts; infrastructure repo owns deployment and operation.

| Task | Deliverable | Acceptance |
| --- | --- | --- |
| **P4.1 Adoption** | Full or selective copy sharing fixes across callers. | Build, test, run without template checkout, custom CLI or template release. |
| **P4.2 Schema/data** | Migrations, grants, verification queries, recovery guide. | Rehearse populated change/interruption; define rollback vs forward repair for real obligations. |
| **P4.3 Trust/providers** | Identity, discovery, cert and mail inputs. | Exercise missing/invalid inputs; list checks needing live env or approved account. |
| **P4.4 Operations** | Signals, dashboards, alerts, retry/escalation runbooks. | Operator locates failure, uncertainty or stalled job and picks safe next action. |
| **P4.5 Artifacts** | Images, config, contracts, health checks, shutdown. | Exercise actual images; record limits, open deps and required deployment evidence. |

**Exit.** Hand backend to frontend and infrastructure; measure brief-to-handoff time, separating repeated infra work, business logic and external setup delays.

### Appointment-service adoption exercise (A2)

Benchmark assembly in a fresh external Go module (no permanent example): user books slot, admin cancels, both notify; lost-reply retry recovers booking; cancel suppresses unsent confirmation, while possible prior provider acceptance stays uncertain for review.

1. Start with one PostgreSQL DB, HTTP command and local durable mail; keep brief, contracts, provider fixture and faults for repeat runs.
2. Record unchanged copies, reconstructed choices, business code and config (call site, SQL, permissions, startup, diagnostics).
3. Exercise success, repeated key, conflicting intent under same key, revoked access, cancel and restart after commit; compare responses, decisions, jobs and provider calls.
4. Lose reply after provider acceptance vs pre-dispatch failure; record operator evidence governing safe repeats.
5. Apply one shared fix (e.g. startup permission check) across callers/binaries, and separately change the cancellation rule in app code.

Repeat after library updates to compare before/after code, library-owned decisions, remaining manual work, deps and diagnostics (plus cross-service repair if another service owns mail). Separate setup delays from app/infra work, verify P4 deliverables and note open infrastructure/live-provider checks.

## Maintenance and decisions to revisit

Reproduce failures on the exact revision before fixing; tie conditional extensions (extra providers, orchestration, CDC, stronger recovery) to a real caller or failure. Pick examples from [patterns](patterns/README.md) and layers from [tests](../tests/README.md).

| Keep for now | Revisit when |
| --- | --- |
| One application Go module and ordinary imports | Real consumers require independent versioning or a release boundary that package separation cannot express. |
| go-zero REST, goctl and explicit command startup | A supported operation demonstrates that native configuration or a different implementation removes repeated failure handling at lower cost. |
| Existing identity provider setup | Another provider can exercise a complete sign-in, renewal, logout and access path. |
| Separate external effect policies, product migrations and service-owned compensation | A concrete second caller shares the entire decision, including stored evidence and recovery, and a common change is safer. |
| Temporary adoption exercise | A permanent example exposes a lifecycle, ownership or recovery failure the existing examples cannot demonstrate. |
