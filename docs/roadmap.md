# Delivery roadmap

[Project status](../README.md) · [Product principles](../AGENTS.md#product-principles) · [Architecture](architecture/README.md) · [Decisions](decisions/README.md) · [Verification](../tests/README.md)

**Help a team launch a product in an evening.** A developer selects capabilities, configures the environment and writes business rules. The toolkit supplies the shared implementation, local setup, checks, diagnostics, recovery and upgrade path. Keep useful patterns in the catalog even when a particular service omits them.

**Next milestone — invite a colleague.** An administrator signs in, invites a colleague to a team and sees the email in a local mailbox. A user outside the team gets no access. Losing the HTTP reply, restarting a worker or redelivering an event must leave one invitation and one durable request to send mail. Then build a booking product with the same components. The time target remains unmeasured.

## Delivery order

| Priority | Outcome | Start and dependencies |
| --- | --- | --- |
| [P0](#p0-repair-the-first-development-loop) | A new service can trust its checks and start with the dependencies it declares. | Start now. Each fix blocks only the path it affects. |
| [P1](#p1-create-a-protected-resource) | Create and read an invitation in an edited product with real sign-in, permissions, service calls and safe retries. | Start alongside P0. Integrate the fixes before accepting the affected combinations. |
| [P2](#p2-deliver-an-email-and-reuse-the-components) | Deliver the invitation, recover interrupted work and reuse the implementation for bookings. | Start local jobs and mail independently. The integrated path needs P1. Mixed jobs and relay need P0.3. |
| [P3](#p3-complete-the-reference-shop) | Complete checkout, reconcile uncertain payments and resume compensation. | Start Catalog, draft handling and the provider simulator early. Integrate each step when its dependencies work. |
| [P4](#p4-upgrade-release-and-recover) | Upgrade edited products and qualify one deployment for specific guarantees. | Start upgrade tests with each capability. Require environment evidence before promotion of the affected release. |

Start with [current evidence](#current-state) and the [criteria for reuse](#when-a-capability-is-ready). The [stage map](#stage-map) connects existing design and test references to this plan. [Pattern priorities](patterns/README.md) describe when to use a pattern. [Maintenance and experiments](#maintenance-and-experiments) can proceed independently.

## Current state

| Available evidence | Remaining gap |
| --- | --- |
| [Foundation](../tests/foundation.md) and [Repository](../tests/repository.md) cover local HTTP, a typed zrpc pair, generation, clean exports, the [first business edit](../tests/adoption/adoption_test.go), images and an offline handoff. | Exercise additional protected operations and multiple peers in a generated product. |
| [Data](../tests/data.md#local-qualification) covers disposable PostgreSQL, concurrent edits, schema upgrades and optional Valkey reads. | Package the repeatable write and replay mechanics for adopters. Verify upgrades with the real predecessor when available. |
| [Messaging](architecture/messaging/qualification.md) includes local jobs, Orders → Audit, redelivery and recovery exercises. [Component preview](../dev/component.md) handles selected changes to edited products. | [Generated services](../dev/templates/product.md#add-a-durable-command) still require owners to implement technical callbacks as well as business effects. [Messaging promotion remains on hold](../tests/messaging-release.md). |
| [Identity](../internal/platform/identity/README.md), [Notifications](../services/notifications/README.md) and the [shop](../services/README.md) describe intended behavior. | Sign-in, reusable authorization, mail delivery, invitations, bookings and full checkout below are planned work. The disposable shop fixture exercises a narrower path. |

Use the linked results at their recorded revisions. Check the actual run on the proposed revision for hosted CI. A local rehearsal, a hosted pass and an operator-approved release answer different questions.

## When a capability is ready

Apply these checks as each capability lands. Start its second use while the first implementation is still easy to change.

| Question | Evidence for reuse |
| --- | --- |
| Can a developer use it immediately? | Export a clean product outside the starter. Select the capability, configure it and observe a real result. Unrelated commands still run without its services or credentials. |
| Can it join an existing service? | Edit business logic first. Preview and apply the addition, regenerate twice and repeat the selection. Preserve user files and applied migrations. A conflict leaves the product unchanged. |
| Who writes what? | [Shared packages](../internal/platform/README.md) or an existing tool own the mechanics. [Generation](../dev/README.md#file-ownership) supplies service bindings, settings, grants and startup. The service supplies business rules, contracts and effects. |
| Can it fail and recover? | Trigger a characteristic failure beside a successful control. Inspect persisted state, the next caller’s result and safe diagnostics. Show how to resume, retry or escalate without guessing the outcome. |
| Can a second service reuse a fix? | Change the event, policy or operation. Use the same implementation in both services, fix it once and verify both independently. Keep each service’s data, credentials and release under its owner. |

Use the [existing verification layers](../tests/README.md#test-ownership). The template tests installation, shared behavior and upgrades. Services test their rules and observable integration. Link results at the scope actually exercised. A package, flag or generated placeholder alone leaves the task open.

## P0 Repair the first development loop

**Implemented and exercised locally.** The [adoption checks](../tests/adoption/adoption_test.go) cover editable HTTP assertions and isolated tool selection. The [PR gate tests](../tests/verification/test_pr_gate.py) check mixed diffs and required results. The [worker rehearsal](../tests/adoption/worker_recovery_test.go) uses exported processes, PostgreSQL and JetStream. Compare [generated readiness](../tests/e2e/generated_readiness_test.go) with [Orders replay](../tests/e2e/messaging_test.go). The task pages below retain the original failure reproductions. Hosted checks and deployment qualification remain separate.

| Task | Change | Acceptance |
| --- | --- | --- |
| **[P0.1 First edit](roadmap/p0/01-first-edit.md)** | Generate an editable operation test. Distinguish a successful build, a test run and a missing required case in [verification](../dev/verify.py). | Change only Solo logic. Input 5 yields 10 and passes. A deliberate multiplier of 3 fails on the response. A package without tests can build, but a missing required assertion fails. |
| **[P0.2 Mixed changes](roadmap/p0/02-mixed-changes.md)** | Make the [PR check selector](../dev/pr_gate.py) combine the checks required by each changed path. Give unknown paths a conservative fallback. | Compare SQL, policy, workflow, Go and unknown changes alone and alongside a README edit. No check disappears. A broken input fails its owning check. Documentation alone keeps the short path. |
| **[P0.3 River workers](roadmap/p0/03-river-workers.md)** | Resolve retained job types per database for every possible maintenance leader. Reject unsupported [worker combinations](../dev/templates/durable.go.tmpl) before writing files. | Persist a local job, add a relay and replace the leader. Both kinds recover with the supported registry. Local work promised without a broker starts and runs with NATS down. |
| **[P0.4 Readiness](roadmap/p0/04-readiness.md)** | Base [readiness](../dev/templates/context.go.tmpl) on operations the process can serve. Selecting idempotency alone proves no local replay path. | Stop the required peer. A remote-only API loses readiness. Orders can still replay an authorized saved decision, while new dependent work fails within budget. Restore the peer and observe recovery. |
| **[P0.5 Tool selection](roadmap/p0/05-tool-selection.md)** | Use the same required tool set for setup, generation and routine product checks. Keep full tool verification for the complete toolchain. | An HTTP-only product passes `just check` after `just tools --api` with no RPC plugins. Missing tools for a selected RPC operation stop generation before files change. |

**Exit.** Repeat the first edit and the supported worker additions in exported products. Verify each failure and its control in the same scope where the developer encounters it.

## P1 Create a protected resource

Use **Invitations** as the first application. The service decides who may invite someone, what makes an invitation unique and how long it remains valid. The toolkit handles identity, access checks, connections and repeat requests.

Start P1.1–P1.5 in parallel. Use the verified identity from P1.5 in P1.6 and enforce that policy before returning any result from P1.7. Include P1.8 in each step.

### Start, extend and call services

| Task | Work | Acceptance |
| --- | --- | --- |
| **P1.1 Local environment** | Extend the [local setup](../deploy/README.md) to start selected resources and resolve peers by service name. Keep interactive development separate from isolated image tests. | Start from a clean export, restart without losing accepted state and run an unrelated HTTP service without store credentials. Add the test issuer and mailbox as their components land. |
| **P1.2 Add capabilities later** | Extend [preview and apply](../dev/component.md) from selected Messaging cases to the dependencies used here. Show the planned files, roles, migrations, tests and a return path before applying. | Add PostgreSQL to an edited API. Compare the result with a fresh selection. Repeating the operation yields no change. Exercise a conflicting edit and a return before deployment. Repeat with Outbox in P2. |
| **P1.3 HTTP contracts** | Generate path and query binding for reads and bounded JSON parsing for writes. Keep the [wire contract](../api/foundation.md) explicit. Separate upload timeouts from handler deadlines and overload. | Read a resource by ID without a JSON body. Reject a second document and oversized writes without mutation. Verify 405 and Allow on parameterized routes. A completed upload followed by slow execution does not produce a read timeout. |
| **P1.4 Service clients** | Use one description of each peer for typed zrpc clients, local DNS, inventory and smoke tests. Own one connection per destination and reserve time for local completion once. Remove inference of the demo Double operation from arbitrary contracts. | Call two different peers, stop each in turn and check required and optional paths. Change an address without editing logic. Verify cancellation, reconnect and drain. A missing operation cannot silently compute a local answer. |

### Sign in and commit the invitation

| Task | Work | Acceptance |
| --- | --- | --- |
| **P1.5 Authentication** | Choose one reference client and integrate a local OIDC issuer and a configurable external issuer under [ADR 004](decisions/004-contracts.md). Keep sign-in separate from API access-token verification. Supply a verified principal for HTTP and RPC. | Complete a local login. Reject an ID token as an API credential, expired credentials and the wrong issuer or audience. Exercise key rotation and issuer outage. A clean product contains no test identities or permissive fallback. |
| **P1.6 Authorization** | Supply reusable role, membership, resource and action checks. The application defines the policy. Verify calling service identity separately from delegated user access. | An administrator invites a member. An outsider and an unauthorized service cannot. Revoke the grant and repeat an accepted request. No saved result is disclosed. |
| **P1.7 Transaction and replay** | Combine [pgx and Goose](decisions/011-postgres.md) with [idempotency](../internal/platform/idempotency/README.md). Share receipt lookup, atomic writes and recovery after a lost reply. The service defines key scope, equivalent intent, result and retention. | Race equal requests, submit changed intent under the same key and lose a commit reply. Observe one stored invitation and the original authorized result after restart. A conflict never overwrites it. Replay avoids an unnecessary peer call. |
| **P1.8 Diagnostics** | Include health, sanitized logs, correlation and failure categories with each capability. Apply the [observability decision](decisions/006-observability.md) before enabling export. | Locate a rejected request, failed dependency and slow write. Check redaction on success, missing routes, overload and panic. An unavailable collector cannot decide the outcome of a transaction. |

**Exit.** In an edited product an administrator can sign in, create and read an invitation, and recover the same result after a lost reply. A second protected operation uses the same policy and transaction mechanics. Exercise another service against the same integrations without copying middleware or connection setup. Email is the next observable result.

## P2 Deliver an email and reuse the components

Start with the [existing Messaging implementation](architecture/messaging/README.md) and [Orders and Audit checks](../tests/messaging.md). Use one mail worker in two examples. Choose the simpler path when the same service owns the write and the email.

| Who owns delivery? | What commits together? | What happens after commit? |
| --- | --- | --- |
| Invitations | Invitation, replay receipt and a River mail job in the service database | The worker sends to a local mailbox. This path needs no broker. |
| Independent Notifications service | Invitations saves the invitation, receipt and Outbox obligation. Notifications saves its Inbox receipt and mail job in its own transaction. | The relay publishes to JetStream. Notifications acknowledges after its commit. The same mail worker handles delivery. |

Start P2.1 and P2.2 with local mail. Develop P2.3 and P2.4 against the existing Orders and Audit examples in parallel. Connect the independent path once both sides work. Exercise P2.5 at each boundary and bring in the second producer from P2.6 as soon as the first event works.

The service supplies the business event, recipient policy, template data and cancellation rules. Keep private invitation links and recipient data out of broadly distributed events and diagnostics. Choose a restricted way for the worker to obtain delivery details before enabling the independent path.

| Task | Work | Acceptance |
| --- | --- | --- |
| **P2.1 Durable jobs** | Package [River](../internal/platform/jobs/README.md) registration, scheduling, bounded attempts, shutdown and recovery. Let the owner define a safe effect and when work becomes obsolete. | Commit a job, stop before its scheduled time and resume afterwards. A rolled-back job never runs. Skip a send when the worker observes a cancelled or superseded invitation before dispatch. Replace a worker during an attempt. |
| **P2.2 Mail** | Provide text and HTML templates, a stable send reference, a local mailbox and one configurable transport. Distinguish queued, accepted, delivered when known, permanently failed and uncertain outcomes. | Inspect the rendered email. Retry a transient refusal within policy. Stop on permanent failure. Lose the reply after acceptance and reconcile by the original reference where supported. Otherwise expose the uncertainty and duplicate risk for review. |
| **P2.3 Outbox** | Finish [transactional enqueue](../internal/platform/outbox/README.md) and generated relay wiring. Share event identity, destination checks, binding to the saved decision, permissions, retry and repair. Keep any additional business veto explicit. | A failed enqueue rolls back the invitation. Commit with the broker down while capacity remains. Restart after a lost publish acknowledgement and verify the same ID, bytes and destination. Missing or conflicting authorization prevents publication. |
| **P2.4 Inbox** | Supply a typed reaction with shared [receipt and acknowledgement handling](../internal/platform/inbox/README.md). Persist the receipt, local effect and required follow-up in the same transaction. | Interrupt the subscriber before commit and again after commit before acknowledgement. Redelivery produces one mail job. Different content under the same identity is isolated for investigation. |
| **P2.5 Recovery** | Expose the oldest unresolved work, exhausted attempts, quarantine and a safe next action. Use [reconciliation and redrive](architecture/messaging/recovery.md) for required effects. Allow a rebuild only where the current state suffices. | Lose the last delivery notice. Detect the gap independently, interrupt repair and resume under the same identity. Missing history remains visible. Trace one invitation from receipt to the worker’s recorded outcome. |
| **P2.6 Second use** | Add another producer to the edited product, then create an independent **Bookings** product. Reuse sign-in, authorization, PostgreSQL, replay, Outbox, Inbox and mail for a booking confirmation. | Replace the invitation event with `BookingConfirmed` in the new product without copying a relay, retry loop, permission adapter or mail worker. Apply a shared fix to both services in the first product. Rehearse carrying it into the second product through a reviewed patch. |

**Exit.** Demonstrate both delivery paths separately. Inspect committed records and the local mailbox after interruptions. One local send obligation does not guarantee exactly one external delivery. Keep real provider qualification in P4.

**Measure the second launch.** For Invitations and Bookings record elapsed time from a clean export to the first authorized write and to the first email. List repeated technical decisions, hand edits outside business code and any configuration that required reading platform internals. Separate dependency installation and external access delays from development time. Use those observations to choose the next simplification. Report whether the evening target was met.

## P3 Complete the reference shop

Use the [reference shop](../services/README.md) to teach decisions that span services. Keep its contracts, sample data and fault controls out of product exports. Use the same generator, packages and operational paths available to adopters.

Connect Catalog to Orders first. Placement starts the reservation flow. Prove the stock and cancellation races in P3.3 before dispatching simulated charges. Connect Notifications to confirmed orders once the payment outcome and final reservation state agree.

| Task | Work and prerequisites | Acceptance |
| --- | --- | --- |
| **P3.1 Catalog** | Provide authoritative product, price and currency snapshots over typed RPC. Demonstrate optional [cache-aside](../internal/platform/cache/README.md) for display reads with explicit freshness and fallback limits. | Checkout works without Valkey. Pause the cache and delay an old fill. Show bounded origin traffic and an authoritative decision even when the displayed price is stale. |
| **P3.2 Orders** | Extend the draft example with authenticated access and a separate placement decision. Use P1 replay and P2 publication. Define which operation wins against expiry. | A saved draft replays during Catalog outage. A draft alone never reserves stock. A stale new quote fails. Concurrent placement and expiry produce one legal outcome with the matching obligation. |
| **P3.3 Inventory** | Reserve, confirm or release against an exact reservation identity. Resolve the [Stage 5 handoff cases](architecture/messaging/review.md#stage-5-handoff) before enabling fulfillment. | Two buyers race for one unit. One wins. Cancellation arriving first prevents a late reservation. A late release cannot credit a confirmed reservation. Redelivery never changes stock twice. |
| **P3.4 Payments** | Start with a simulator and a stable provider key. Add durable inquiry and reconciliation before connecting payment dispatch to reservations. | Accept a charge and drop the reply. Keep the payment pending and stock held. Resume after restart, recover the original outcome and verify the provider action count. A timeout alone cannot trigger compensation. |
| **P3.5 Saga and notifications** | Use [choreography](patterns/research/saga-choreography.md) with Orders responsible for resolving a definitive decline. Reuse the P2 worker for independent Notifications. | Complete a successful purchase and a rejected reservation. Interrupt compensation after a decline. A replacement resumes the same release and verifies it before cancellation completes. Mail failure leaves a confirmed order intact. |

**Exit.** Run the [shop failure rehearsal](../services/README.md#failure-rehearsal) across independently started commands. Inspect owner records, outstanding obligations and provider history after recovery. Keep the disposable draft test as the smaller regression. Add a Gateway when a public operation actually needs aggregation.

## P4 Upgrade, release and recover

Choose one target environment. The deployment owner supplies trust roots, a registry, supported providers and recovery objectives. Until those inputs exist, continue local rehearsals and leave deployment claims open. The shop payment simulator stays isolated. A product can qualify independently of unrelated shop examples.

| Task | Owner and work | Acceptance |
| --- | --- | --- |
| **P4.1 Upgrades** | Template maintainers exercise [one reviewed release step](decisions/003-distribution.md) on both edited products. Service owners retain migration history and old readers. | Repeat P2.6 with an actual release change. Regeneration preserves custom logic. A conflict stops before mutation. Verify the return patch before deployment and old and new readers with outstanding work. |
| **P4.2 Schema and rollout** | Service owners rehearse [schema releases](decisions/011-postgres.md) on populated databases. Distinguish ordinary migrations from long online operations with an explicit recovery procedure. | Interrupt a concurrent index build and inspect the resulting object and history before retrying. Exercise session loss and competing runners. Demonstrate rollback before incompatible writes and forward repair after the cutoff. |
| **P4.3 Trust and providers** | The deployment owner selects the issuer, service trust roots, credentials, DNS, registry and mail transport. Keep local-only identities and endpoints isolated. | Verify mutual service authentication, credential rotation and denied access. Complete login and send to an approved test recipient. Document what the provider can prove after a lost reply. |
| **P4.4 Operations** | Operators define workload, outage, retention and recovery objectives for the selected promises. Exercise [signals](operations/README.md#signals-and-dashboards) and [independent restore](operations/restore.md) with outstanding work. | Follow an authorized request through RPC, database and queues. Verify redaction, exporter outage, backlog alert and resolution. Fence external effects during restore, reconcile histories and measure catch-up and residual loss against agreed limits. |
| **P4.5 Promotion** | Release owners verify the [candidate](operations/release.md), service and migration artifacts, source access, compatibility, signer and destination. Promote the tested digest under [ADR 007](decisions/007-release.md). | Reject an altered artifact. Exercise the actual predecessor when one exists. Repeat applicable failures in the target environment. Record remaining limitations and the operator’s decision for that digest. |

### Before publishing the first template release

* Build, run and verify an exported product outside the source checkout. Confirm it contains no sample shop, credentials or runtime dependency on the starter.
* Add a service and a capability after business edits. Show a successful upgrade, a refused conflict and the applicable rollback or recovery path. Include configuration, grants, migrations, diagnostics, checks and operating instructions.
* State supported versions, remaining provider setup and limits of each claim. Verify the [security reporting route](../SECURITY.md#reporting) and the owners of the distributed product.
* Keep the [six Messaging gates and failure matrix](../tests/messaging-release.md#six-adr-005-gates) open until the responsible owners supply evidence. Local development on P1–P3 can proceed during that hold.

**Exit.** Publish only the scope established by the evidence. A synthetic predecessor, offline candidate or simulator cannot authorize deployment or establish a real provider guarantee.

## Maintenance and experiments

| When | Action and decision criterion |
| --- | --- |
| Now, alongside P0 | Suspend automatic revert proposals when the [main guard](../dev/main_guard.py) cannot reproduce the failed check. Retain the failing command and commit range. Resume automation only after the parent, suspect revision and proposed rollback reproduce the expected outcomes. |
| After P0.1 and P0.2 | Align local and hosted PR selection. Compare mixed changes, deletions and shared inputs. Retire unused branches after checking manual entry points. Move duplicate integration checks to cheaper tests only when the replacement catches the same defect and passes the control. |
| Alongside P1.4 | Keep go-zero and zrpc as the working path. Compare the full Quotes and Rates pair with direct grpc-go under equivalent contracts, reconnect, deadlines, tracing and shutdown. Consider migration only if build, runtime and maintenance savings justify the change. |
| Before changing release scope | Identify who consumes the offline handoff. Compare an independent command with a shared change affecting several commands. Preserve the existing receipt and verifier for current consumers. Narrow checks only after proving which commands and artifacts depend on each input. |
| After independent adoption | Extract a versioned Go library when separate products repeatedly need the same fixes, share a stable contract and have a maintenance owner. Keep service migrations and wiring in reviewed product changes. |

Prefer one supported integration for each common need. Revisit a dedicated registry if environment discovery cannot meet a real routing requirement, an orchestrator if coordination needs durable cross-step timers, or CDC if an operated change feed or measured replay workload justifies it. Add another provider or deployment profile for a concrete adopter. Keep the [pattern catalog](patterns/README.md) available without requiring every product to install every pattern.

## Stage map

Stage numbers identify existing design areas. Work in a later area can start as soon as the relevant consumer exists.

| Stage | Where to continue |
| --- | --- |
| 1. Foundation | P0.1, P0.4 and P1 cover the first edit, request handling, identity and peer calls. |
| 2. Repository | P0.2, P0.5, P1.1 and P4.5 cover checks, developer setup and independent images. |
| 3. Data | P1.7, P3.1 and P4.2 cover safe writes, optional reads and schema recovery. |
| 4. Messaging | P0.3 and P2 use the [implementation guide](architecture/messaging/README.md). P4 owns deployment evidence. |
| 5. Reference services | P3 covers checkout. Invitations and Bookings exercise shared components earlier. |
| 6. Observability | P1.8 starts diagnostics. P2 and P3 extend them with each new operation. P4.4 verifies collection and response. |
| 7. Generator | P1.2, P2.6 and P4.1 cover adding capabilities, repeat use and reviewed upgrades. |
| 8. Reliability | Each capability includes failure and recovery checks. P4 covers the [release window](decisions/007-release.md) and deployment rehearsal. |
