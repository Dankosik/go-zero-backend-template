# Delivery roadmap

[Project status](../README.md) · [Product principles](../AGENTS.md#product-principles) · [Architecture](architecture/README.md) · [Decisions](decisions/README.md) · [Verification](../tests/README.md)

**Help a team launch a usable product in an evening.** Start each capability with an end user’s action and the behavior of the deployed server. An AI agent can assemble the application from ordinary Go packages, configuration and existing tools. Keep the hard parts reusable across products. See the [product vision](vision.md).

**Next milestone — invite a colleague.** In P1 an administrator signs in through the application, creates an invitation and can recover the result after a lost reply. In P2 the colleague receives the email. Repeat the path in Bookings and measure time to a usable deployment. The time target remains unverified.

## Delivery order

| Priority | Outcome | Start and dependencies |
| --- | --- | --- |
| [P0](#p0-repair-the-first-development-loop) | Trust the existing checks and service startup behavior. | Implemented and exercised locally. Keep the regression tests below. |
| [P1](#p1-create-a-protected-resource) | An authorized user can create and read an invitation through the product and retry safely. | Start with the serving environment, HTTP contract and end-user sign-in. Agree on identity before binding permissions and replay. |
| [P2](#p2-deliver-an-email-and-reuse-the-components) | The recipient gets the email. Recover interrupted work and reuse the implementation for bookings. | Start the worker and provider integration independently. Connect to the P1 transaction. Mixed jobs and relay rely on P0.3. |
| [P3](#p3-complete-the-reference-shop) | A buyer can complete checkout or recover from a failed purchase. | Reuse P1 and P2. Start Catalog, draft handling and the payment simulator early. |
| [P4](#p4-upgrade-release-and-recover) | Qualify the same server implementation for one deployment, upgrade and recovery. | Design for deployment from P1. Require evidence for each production claim before promotion. |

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

Apply these questions as each capability lands. Define one supported path from the product client to a durable or otherwise observable outcome. Keep tests and local environments on the same server path.

| Question | Evidence for reuse |
| --- | --- |
| Can a user complete the action? | Exercise the application contract against a running server outside the starter. Check both the response and its effect. Unrelated services still run without the new dependencies or credentials. |
| Can an agent integrate it into an edited product? | Start with existing business logic. Review the diff, preserve user files and applied migrations, verify clean regeneration where applicable and repeat the change without duplication. A conflicting automated update leaves the product unchanged. |
| What should the toolkit own? | Prefer existing libraries and [shared packages](../internal/platform/README.md) for runtime behavior. The service owns business rules, contracts and effects. Justify custom [generation](../dev/README.md#file-ownership) or tooling by a specific error avoided or a demonstrated saving over direct integration. |
| Can it fail and recover? | Trigger a characteristic failure beside a successful control. Inspect persisted state, the next caller’s result and safe diagnostics. Show how to resume, retry or escalate without guessing the outcome. |
| Can a second service reuse a fix? | Change the event, policy or operation. Use the same implementation in both services, fix it once and verify both independently. Keep each service’s data, credentials and release under its owner. |

Use the [existing verification layers](../tests/README.md#test-ownership). The template tests shared behavior, adoption and upgrades. Services test their rules and observable integration. Distinguish the running server, a controlled test of that server and a deployment verified with its providers. A scaffold, local login or test mailbox alone leaves the corresponding product task open.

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

Use **Invitations** as the first application. The service owns who may invite someone, what makes an invitation unique and how long it remains valid. The toolkit supplies the server integrations. Specify the boundary with an actual web or mobile application. A new frontend, developer CLI and dedicated local sign-in flow are outside P1.

**Suggested design order.** Begin P1.1, P1.3 and P1.5 together. Then design P1.2 around runtime and database ownership, P1.4 around networking, deadlines and service identity, and P1.6 around the verified caller and resource. P1.7 needs the transaction boundary, request contract and access policy before it can promise safe replay. Design diagnostics in every step and reconcile them in P1.8. Independent research can start earlier.

### Run the service and handle requests

| Task | Work | Acceptance |
| --- | --- | --- |
| **P1.1 Service runtime** | Define how a deployed service gets its listener, dependency addresses, credentials and trust configuration. Separate provisioning and migration from startup. Specify health, drain and restart behavior. Keep the [isolated setup](../deploy/README.md) for tests. | Start the serving binary with deployment settings. Missing required trust or credentials prevents serving. Resolve a named dependency, restart with accepted state intact and run an independent API without store credentials. Keep anonymous local defaults isolated. |
| **P1.2 Integrate a capability** | Connect PostgreSQL to an edited Invitations API with shared Go code, configuration, roles and service-owned SQL. Compare direct integration with the existing [component installer](../dev/component.md). Extend tooling only for an identified gap. | Create and read a record after restart. Compare with a fresh product. Preserve edits and migration history. Verify repeatability and recovery before and after applying SQL. For automated updates test conflict refusal and return before deployment. |
| **P1.3 HTTP contracts** | Define creation and retrieval for the application client. Use go-zero for path and query binding where it fits. Bound JSON writes and specify [public errors](../api/foundation.md), retry semantics and access checks. | Read by ID without a body. Invalid or oversized writes cause no mutation. Verify 405 and Allow on parameterized routes. Distinguish upload timeout, execution deadline and overload. Preserve edited handlers and tests. |
| **P1.4 Service clients** | Resolve typed zrpc peers by name in the target environment. Reuse one description for connections, inventory and tests. Own one connection per destination and reserve time for local completion once. Remove inference of the demo Double operation. | Exercise two peers, change an address without editing logic and stop each peer in turn. Verify peer identity, required and optional paths, cancellation, reconnect and drain. A missing operation cannot silently compute a local answer. |

### Sign in and commit the invitation

| Task | Work | Acceptance |
| --- | --- | --- |
| **P1.5 Authentication** | Choose one product sign-in flow and a production identity provider under [ADR 004](decisions/004-contracts.md). Define client, provider and server responsibilities for enrollment where offered, login, account mapping, session renewal and logout. Expose a verified user to HTTP and authorized RPC handlers. | Exercise a user signing in through the application contract, calling a protected API and signing out. Verify the effect of logout on existing credentials. Reject an ID token as API access, expired credentials and the wrong issuer or audience. Exercise rotation and provider outage. No developer login command or test identity is required. |
| **P1.6 Authorization** | Apply reusable action, membership and resource checks to the current account. The service defines policy. Distinguish calling service identity from delegated user access. Specify when changes to permissions take effect. | An administrator invites a member. An outsider and an unauthorized service cannot. Revoke the grant and repeat an accepted request. No saved result is disclosed. Enforce the policy at the service that owns the resource. |
| **P1.7 Transaction and replay** | Combine [pgx and Goose](decisions/011-postgres.md) with [idempotency](../internal/platform/idempotency/README.md). Define the scope, intent, retention and result of a repeat request separately from invitation uniqueness. Commit the winning change and result together. | Race equal and conflicting requests. Lose a commit reply and retry on another replica. Recover one authorized result with no duplicate write or unnecessary business lookup. Preserve current access checks. Distinguish confirmed rollback from an unknown outcome. |
| **P1.8 Diagnostics** | Let an operator trace a missing invitation through access checks, RPC, database and replay. Include readiness, safe correlation, failure categories and recovery guidance. Apply [ADR 006](decisions/006-observability.md) before enabling export. | Distinguish rejection, dependency failure, slow write and committed result after a lost reply. Verify redaction on success, missing routes, overload and panic. A collector outage cannot decide a transaction. |

**Exit.** Through the intended application contract an administrator signs in, creates and reads an invitation, and recovers the same result after a lost reply. A second protected operation and a second service reuse the access checks, transaction handling and client setup without copying infrastructure. Test the actual server path with controlled dependencies. Document what still requires target-environment evidence. Email delivery follows in P2.

## P2 Deliver an email and reuse the components

Start with [Messaging](architecture/messaging/README.md) and the [Orders and Audit checks](../tests/messaging.md). Deliver through one supported mail provider. Use the same worker for both ownership models. Adopt independent Notifications only when a separate service needs to own delivery.

| Who owns delivery? | What commits together? | What happens after commit? |
| --- | --- | --- |
| Invitations | Invitation, replay receipt and a River mail job in the service database | The worker sends through the provider. This path needs no broker. |
| Independent Notifications service | Invitations saves the invitation, receipt and Outbox obligation. Notifications saves its Inbox receipt and mail job in its own transaction. | The relay publishes to JetStream. Notifications acknowledges after its commit. The same mail worker handles delivery. |

Start P2.1 and P2.2 with delivery owned by Invitations. Develop P2.3 and P2.4 against the existing Orders and Audit examples in parallel. Exercise P2.5 at each boundary. Try a second producer from P2.6 as soon as the first event works.

The service supplies the business event, recipient policy, template data and cancellation rules. Keep private invitation links and recipient data out of broadly distributed events and diagnostics. Choose a restricted way for the worker to obtain delivery details before enabling the independent path.

| Task | Work | Acceptance |
| --- | --- | --- |
| **P2.1 Durable jobs** | Package [River](../internal/platform/jobs/README.md) registration, scheduling, bounded attempts, shutdown and recovery. Let the owner define a safe effect and when work becomes obsolete. | Commit a job, stop before its scheduled time and resume afterwards. A rolled-back job never runs. Skip a send when the worker observes a cancelled or superseded invitation before dispatch. Replace a worker during an attempt. |
| **P2.2 Mail** | Choose one provider and implement its transport, sender configuration, text and HTML templates and a stable send reference. Distinguish queued, accepted, delivered when known, permanently failed and uncertain outcomes. | Verify provider acceptance and receipt at an approved test address. Retry transient refusals within policy, stop on permanent failure and reconcile a lost reply where supported. Otherwise expose the uncertainty and duplicate risk for review. |
| **P2.3 Outbox** | Finish [transactional enqueue](../internal/platform/outbox/README.md) and generated relay wiring. Share event identity, destination checks, binding to the saved decision, permissions, retry and repair. Keep any additional business veto explicit. | A failed enqueue rolls back the invitation. Commit with the broker down while capacity remains. Restart after a lost publish acknowledgement and verify the same ID, bytes and destination. Missing or conflicting authorization prevents publication. |
| **P2.4 Inbox** | Supply a typed reaction with shared [receipt and acknowledgement handling](../internal/platform/inbox/README.md). Persist the receipt, local effect and required follow-up in the same transaction. | Interrupt the subscriber before commit and again after commit before acknowledgement. Redelivery produces one mail job. Different content under the same identity is isolated for investigation. |
| **P2.5 Recovery** | Expose the oldest unresolved work, exhausted attempts, quarantine and a safe next action. Use [reconciliation and redrive](architecture/messaging/recovery.md) for required effects. Allow a rebuild only where the current state suffices. | Lose the last delivery notice. Detect the gap independently, interrupt repair and resume under the same identity. Missing history remains visible. Trace one invitation from receipt to the worker’s recorded outcome. |
| **P2.6 Second use** | Add another producer to the edited product, then create an independent **Bookings** product. Reuse sign-in, authorization, PostgreSQL, replay, Outbox, Inbox and mail for a booking confirmation. | Replace the invitation event with `BookingConfirmed` in the new product without copying a relay, retry loop, permission adapter or mail worker. Apply a shared fix to both services in the first product. Rehearse carrying it into the second product through a reviewed patch. |

**Exit.** Exercise both delivery paths separately through the same worker. Observe the records after interruption and the recipient’s result. Use a disposable mailbox to test rendering and faults. Keep provider delivery open until verified with an authorized recipient. One durable obligation cannot guarantee exactly one external delivery.

**Measure the second launch.** For Invitations and Bookings measure time from the product brief to a user signing in, completing the first authorized action and receiving the email in a deployed product. Separate business work, repeated integration work and external setup delays. Report a rehearsal separately if the deployment or provider is unavailable.

## P3 Complete the reference shop

Use the [reference shop](../services/README.md) to exercise the production service boundaries behind a purchase. Keep its contracts, sample data and fault controls out of product exports. Use the same packages and operational paths available to adopters. The simulated payment provider lets tests control outcomes and provides no evidence about live charges.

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

Qualify the server paths designed in P1–P3 in one target environment. The deployment owner supplies trust roots, a registry, supported providers and recovery objectives. Record exactly what was verified with that configuration. Keep production claims open when evidence is missing. The shop payment simulator stays isolated. A product can qualify independently of unrelated shop examples.

| Task | Owner and work | Acceptance |
| --- | --- | --- |
| **P4.1 Upgrades** | Template maintainers exercise [one reviewed release step](decisions/003-distribution.md) on both edited products. Service owners retain migration history and old readers. | Repeat P2.6 with an actual release change. Regeneration preserves custom logic. A conflict stops before mutation. Verify the return patch before deployment and old and new readers with outstanding work. |
| **P4.2 Schema and rollout** | Service owners rehearse [schema releases](decisions/011-postgres.md) on populated databases. Distinguish ordinary migrations from long online operations with an explicit recovery procedure. | Interrupt a concurrent index build and inspect the resulting object and history before retrying. Exercise session loss and competing runners. Demonstrate rollback before incompatible writes and forward repair after the cutoff. |
| **P4.3 Trust and providers** | Verify the P1 identity and connection settings and P2 mail transport using the deployment owner’s issuer, trust roots, credentials, DNS, registry and sender domain. Keep test identities and endpoints isolated. | Verify mutual service authentication, credential rotation and denied access. Repeat the application sign-in and mail delivery with authorized test accounts in the target environment. Document what the provider can prove after a lost reply. |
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
| When maintaining the main guard | Suspend automatic revert proposals when the [main guard](../dev/main_guard.py) cannot reproduce the failed check. Retain the failing command and commit range. Resume automation only after the parent, suspect revision and proposed rollback reproduce the expected outcomes. |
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
| 2. Repository | P0.2, P0.5, P1.1 and P4.5 cover checks, runtime configuration and independent images. |
| 3. Data | P1.7, P3.1 and P4.2 cover safe writes, optional reads and schema recovery. |
| 4. Messaging | P0.3 and P2 use the [implementation guide](architecture/messaging/README.md). P4 owns deployment evidence. |
| 5. Reference services | P3 covers checkout. Invitations and Bookings exercise shared components earlier. |
| 6. Observability | Include diagnostics from P1.1. P1.8 checks the combined path. P2 and P3 extend it. P4.4 verifies collection and response. |
| 7. Generator | P1.2, P2.6 and P4.1 test adoption and upgrades. Use generation for reproducibility or proven repeatable work. |
| 8. Reliability | Each capability includes failure and recovery checks. P4 covers the [release window](decisions/007-release.md) and deployment rehearsal. |
