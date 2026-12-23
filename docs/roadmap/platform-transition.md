# Platform transition plan

[Delivery roadmap](../roadmap.md) · [Product vision](../vision.md) · [Source ownership](../decisions/003-distribution.md) · [Package catalog](../../internal/platform/README.md) · [Verification](../../tests/README.md)

**First architectural change — [M1](#m1-share-the-local-mail-worker).** Booking and Invitations now supply their own message sources and delivery rules to one shared worker assembly.

This plan tracks implementation and acceptance separately. See the [capability status](../roadmap.md#current-state) for the available examples. A product [owns the whole library or selected packages](../decisions/003-distribution.md) with their dependencies and tests. Its processes can share one implementation.

The first wave includes the [first-attempt check](../../examples/invitations/integration/recovery_test.go), [JetStream startup tests](../../tests/integration/jetstream/startup_test.go), [mail schema upgrade](../../tests/messaging/database/mail_schema_test.go), [delegated write during RPC drain](../../examples/invitations/integration/delegation_test.go) and [Saga](#s3-complete-the-inventory-and-payments-saga). F-009 covers JetStream only. F-010 and F-011 remain separate work. The RPC implementation still uses zrpc.

## Target architecture

Start with one application Go module. Let a command choose a ready implementation or compose its underlying components directly. A custom provider supplies an adapter and proves its own retry and confirmation semantics. Keep Go types and native transactions accessible when composing components.

| Responsibility | Shared implementation | Decision left to the application |
| --- | --- | --- |
| Process and transport | Configuration checks, safe logging, telemetry, trust setup, admission, connection management and shutdown | Required resources, deployment topology, access policy, fallback and time budgets |
| Data | Pool setup, bounded acquisition, transaction outcomes, receipts and optional display caching | SQL, grants, atomic boundary, equality of repeated requests, access on replay and tolerable staleness |
| Jobs and mail | Transactional enqueue, worker setup, attempts, provider adapter and recovery mechanics | Recipient, content, eligibility, send deadline and action after uncertainty |
| Events and compensation | Outbox, relay, Inbox, acknowledgement, quarantine, reconciliation and redrive | Event identity and meaning, destination, local effect, proof of completion and authority to compensate |
| Operation and release | Diagnostics, portable checks and recovery procedures for each component | Product credentials, retained data and obligations, release sequencing and the deployment owner's runbook |

Keep imports directed from commands and applications to library packages. A library may accept an application function without importing its owner. A producer can enqueue without starting a worker. A recovery command can share logging without loading server signal handlers. Use the existing [dependency checks](../../dev/check_boundaries.go) to protect these boundaries. A longer copy recipe can be worthwhile when it removes repeated decisions from callers.

## First wave and dependencies

The task IDs below identify work across the [product milestones](../roadmap.md#delivery-order). They also show which changes can proceed independently. A task may take several reviews where deployment or rollback differs.

| Start together | Coordinate before combining |
| --- | --- |
| [Baseline and integration](#stage-0-record-the-baseline-and-reconcile-existing-work) | Record the original product exercise before M1 lands. Reconcile overlapping edits before assigning the same files to another change. |
| [D1–D4](#stage-1-repair-observable-failures) and [M1](#m1-share-the-local-mail-worker) | Stabilize observation in D1 before treating the worker results as reliable. Coordinate D2 with edits to Jobs, D3 with Event Mail migrations and D4 with peer tracing. |
| [S3](#s3-complete-the-inventory-and-payments-saga) and [A1](#a1-verify-both-ways-of-taking-the-library) | Integrate shared changes to adoption tests and import checks once. Rerun both consumer paths on the combined tree. |
| [T1–T3](#stage-3-transport-and-identity) and [B1–B2](#stage-4-database-operations-and-replay) comparisons | Keep fixes to current behavior independently releasable. Decide on a transport or database API after testing the callers it would replace. |

**Priority rule.** Fix an observed breach of an operation's promise before relying on that promise. Share a mechanism when the same correction belongs in several callers. Keep a working implementation if the alternative adds more coordination than it removes. An optional experiment never blocks an unrelated product milestone.

The work can proceed in these sequences after the first wave.

* **Mail and Jobs.** Land M1 independently of the transport work. Follow M2 with M3. M4 depends on the recovery queries, and M5 depends on D2. Neither needs a new worker framework.
* **Network and storage.** Finish D4 before deciding T2. Run T1 and T3 separately where their callers differ. Compare B2 only after B1 makes connection ownership observable.
* **Events.** S1 and S3 can progress independently. Use their actual subscribers to decide S2. V1 can wait until both provider paths have reproducible failure cases.
* **Product handoff.** Use A1 as the library changes. Repeat A2 for the product's chosen capabilities once the affected paths meet their acceptance criteria.

## Stage 0 Record the baseline and reconcile existing work

**Start now.** Save a comparison point for [A2](#a2-repeat-the-product-exercise-and-hand-it-over). Reconcile outstanding work against the current main branch by content. A branch or a prototype alone does not close a task.

### Build a small appointment service

Use a fresh module outside the checkout. A user books an available slot. An administrator cancels it. Both decisions create a notification. A retry after a lost response must recover the same booking. For this exercise, suppress an unsent confirmation after cancellation. If a provider may already have accepted the message, preserve the uncertainty for review.

1. Start with one database, an HTTP command and durable local mail. Keep the product brief, contracts, provider fixture and failure conditions available for the repeat run. The exercise needs no permanent new example.
2. Record what the agent copied unchanged, which technical choices it had to reconstruct, what it wrote for the business and what it configured. Include the call site, SQL, permissions, startup and diagnostics.
3. Exercise success, a repeated key, changed intent under that key, revoked access, cancellation and restart after commit. Compare the response, persisted decisions, delivery jobs and requests seen by the provider.
4. Lose a response after the provider accepts the request. Contrast that with a failure before dispatch. Record the evidence an operator uses to decide what may be repeated.
5. Pick one shared correction, such as a startup permission check. Identify which implementations, callers and binaries need to change. Separately change the cancellation rule and identify which application code owns it.

**Done** when another agent can repeat the exercise under the same conditions and explain what the library still leaves to each service. Record missing evidence if the environment prevents a step. Keep setup delays separate from application and infrastructure work.

### Integrate work already under way

At the [planning revision](https://github.com/Dankosik/go-zero-backend-template/commit/5336238979dc158069917c7320d0ffbd533c6eb8), the following changes still needed integration. Check what has landed before implementing any of them. Preserve the changes to Jobs error handling and RPC spans in [PR 223](https://github.com/Dankosik/go-zero-backend-template/pull/223).

| Work to reconcile | Review together | Acceptance before closing |
| --- | --- | --- |
| Library replacements | Named pgx rows and arguments, trace context, duration and reason parsing, Redis test transport, JSON events from nested Go tests | Swapping two same-type SQL columns preserves the operator decision. Verify NULL values, one payment fact, trace isolation, shutdown messages, cache failures and the exact adopted test names. |
| Reuse of existing tools | Notes and YAML loading, result collection, database test polling and atomic publication of Orders pressure status | Reject a second configuration document. Observe the prior status after a failed write and from an already open reader. Recheck module files and the [cache adoption check](../../tests/adoption/cache_test.go) with the first change. |
| Inventory and Payments integration | Saga, [Inventory adoption](../../tests/adoption/inventory_adoption_test.go), [Payments adoption](../../examples/payments/integration/payment_adoption_test.go) and import boundaries | Keep both standalone products usable. Exercise the [S3 scenarios](#s3-complete-the-inventory-and-payments-saga) on the combined revision. |

Review each change separately. When branches share module files, test helpers or package boundaries, assign the overlap to one writer and check the integrated results. Do not retain duplicate implementations to ease the merge.

## Stage 1 Repair observable failures

**Priority now.** Reproduce the reported symptom on the target revision. Keep a success case and a failure case that would detect the original mistake. If the symptom no longer occurs, record the remaining uncertainty before changing the contract.

### D1 Observe the first mail attempt reliably

The [Invitations recovery exercise](../../examples/invitations/integration/recovery_test.go) can observe a completed retry while it is still checking the first uncertain attempt. Control when the test releases the next attempt. Verify the first error, delivery state, attempt number and POST count before allowing the retry. Keep an independent check of automatic retry under ordinary scheduling.

**Done** when delaying the observer preserves the result, omitting the first uncertainty would fail the check, and the normal retry still completes. Keep this change in the test harness. Leave production retry intervals intact.

### D2 Preserve interruption during startup

Use [issue 199](https://github.com/Dankosik/go-zero-backend-template/issues/199) for the existing work. Separate the two startup failures from the question about worker middleware.

| Task | Check with the actual dependency | Acceptance |
| --- | --- | --- |
| F-010 · [Jobs](../../internal/platform/jobs/client.go) | Hold the retained-kind query open. Separately interrupt client startup. Exercise cancellation, expiry, healthy startup and a SQL error while the caller remains live. | The caller can identify its cancellation or deadline with `errors.Is`. A genuine dependency failure remains distinguishable. Release startup resources on every exit. |
| F-009 · [JetStream](../../internal/platform/jetstream/client.go) | Delay connection and flush separately. Distinguish the caller's deadline from the internal connection timeout and a broker failure. | Observe when the call returns and that no connection survives failed startup. Changing the error text alone cannot establish cancellation. |
| F-011 · Worker middleware | Check a failure before the handler, panic and a failure after successful work. Compare River state, logs and recorded attempts. | One accounted outcome and a safe stored reason for every supported path. If an extension lies outside that guarantee, define its supported boundary explicitly. |

Preserve operator diagnostics during rollback. Changing startup classification gives no permission to repeat a previously attempted external effect.

### D3 Keep pending mail consistent across databases

The [mail schema](../../internal/platform/mail/enqueue/schema.sql) requires zero attempts and no uncertainty timestamp for a pending delivery. Compare [Event Mail](../../examples/invitations/events/mail/migrations/00003_mail_deliveries.sql) with local Jobs in [Booking](../../examples/booking/jobs/migrations/00003_river.sql) and [Invitations](../../examples/invitations/jobs/migrations/00003_river.sql).

Apply the actual migrations. Under the intended writer roles, store a valid pending row, then try a positive attempt count and a non-null uncertainty timestamp independently. Introduce a new migration where the constraint is missing. Identify existing contradictory rows before validation and resolve them from delivery evidence.

**Done** when all three schemas reject both contradictions and allow normal delivery, retry and recovery. Verify a populated upgrade and startup using the restricted roles. Preserve applied SQL. Never reset evidence or resend a message to make validation pass. Repair forward if an older writer would violate the new constraint.

### D4 Distinguish RPC refusal from an unknown write

Reproduce the early [server rejection](../../internal/platform/peer/server.go) on an open connection during drain. Observe handler entry, the durable effect, the trailer delivered to the client and the [portal response](../../internal/platform/delegation/http.go). Exercise the actual transport before changing zrpc.

* A proved refusal before handler entry with a delivered `write-outcome: uncommitted` yields `503 dependency_unavailable`.
* A lost reply with no proof of refusal preserves `500 outcome_unknown` and the original operation key. A timeout alone cannot prove rollback.
* Verify an ordinary success, a busy server, an incomplete request and an admitted operation finishing during shutdown. Check caller reserve classification and the mapping of a confirmed aborted commit separately.

**Done** when the caller can distinguish these cases without losing the bounded read and drain behavior. Fall back to the conservative unknown result if proof cannot be delivered.

## Stage 2 Share worker startup and recovery

### M1 Share the local mail worker

**First architecture PR.** [Booking](../../examples/booking/jobs/cmd/worker/main.go) and [Invitations](../../examples/invitations/jobs/cmd/worker/main.go) supply different source packages to the [shared local worker](../../internal/platform/mail/resendworker/worker.go). Keep [mail enqueue](../../examples/booking/jobs/producer/enqueue.go) inside the business transaction. Leave remote preparation on its own path.

1. Introduce a local Resend assembly under `internal/platform/mail/resendworker`. The proposed `Local` value takes the application's source access check and transactional preparation function. Require both. Keep transport injection available for tests.
2. Reuse [Jobs startup](../../internal/platform/jobs/command.go) for signals, pool ownership, telemetry and shutdown. The assembly checks source and delivery access, builds the provider, registers the queue and sets the worker budgets. The application still owns recipient selection, templates, expiry and cancellation.
3. Move both commands and their integration callers to the same implementation. Delete the old setup paths and temporary aliases. Preserve YAML settings, `-f`, queue and job identities, grants, template versions and pending rows. An application with its own registry can continue using [the worker](../../internal/platform/mail/worker/worker.go) directly.
4. Update the [catalog](../../internal/platform/README.md), copy guide and two examples. Verify a fresh product can start its worker without importing the template. The producer must stay independent of worker startup. Recovery must stay free of `core/proc`.

**Done** when missing read or update privileges stop startup before the first send, unknown retained kinds fail closed, and both products handle success, address changes, revocation, lost responses, exhaustion, recovery and shutdown. A correction to worker startup now has one owner. A change to Booking's recipient rule affects only Booking.

Use the current [tool setup](../development/README.md#set-up-the-tools) and a disposable Docker environment. Confirm these selectors actually run their intended cases on the target revision.

```sh
just boundaries
go test -race -count=1 ./internal/platform/mail/... ./internal/platform/jobs/...
go test -race -count=1 -tags=integration -run '^TestBooking(MailDelivery|HTTPAndRPCMailDelivery|MailRecovery)$' ./examples/booking/integration
go test -race -count=1 -tags=integration -run '^TestInvitation(Dispatch|MailRecovery)$' ./examples/invitations/integration
go test -count=1 -tags=integration -run '^TestBookingAdoption$' ./tests/adoption
go test -count=1 -tags=integration -run '^TestInvitationObligations$/^jobs$' ./tests/adoption
```

**Rollback.** Drain the new worker before restoring both former commands. Keep delivery identifiers and job rows. Reconcile a possible provider acceptance before authorizing a repeat.

### M2 to M5 Share the remaining common decisions

| Priority and task | Work and ownership | Done when |
| --- | --- | --- |
| Next · M2 Safe diagnostics | Reconcile [runtime logging](../../internal/platform/runtime/log.go) changes first. Extract logging independent of server signals for Mail, Payments and Inbox recovery. Check explicit error output as well as logx. | A successful report alone uses stdout. Diagnostics go to stderr even during startup. Private test markers stay out of public output. Interrupts retain the correct process result. |
| After M2 · M3 Recovery commands | Share configuration, approval file checks, strict decoding, operator matching, cancellation and report output between [Mail](../../internal/platform/mail/recover/command.go) and [Payments](../../examples/payments/recover/command.go). Keep approval semantics, transaction checks and decisions with each domain. | Reject extra arguments, unknown fields, extra documents, invalid file permissions and a different operator before acting. Repeating an identical decision recovers the result. A conflicting decision changes nothing. |
| After pgx integration · M4 River repair | Share postconditions of `JobRetryTx` across Mail, Payments and [Outbox](../../internal/platform/outbox/repair/repair.go). Keep authorization, sibling jobs and additional attempt limits with the caller. | Verify ID, kind, queue, attempt, available state, finalization and remaining attempts. Cover missing and running jobs, a stale attempt and a lost commit reply. Preserve the payment inquiry limit. |
| After D2 and Jobs changes · M5 Domain ownership | Move mail and publication reasons out of [Jobs](../../internal/platform/jobs/enqueue/errors.go) using the existing checked reason contract. Separately make telemetry selection explicit and move example-specific [degradation reasons](../../internal/platform/runtime/operation.go) to their owners. | Stored reasons remain readable. Wrapped and joined errors stay safe. Check one attempt record and actual signal export. Update dashboards before changing labels. |

M3 and M4 can proceed together when their files are independent. Roll back each shared mechanism with its callers. Preserve operator decisions, pending work and the meaning of recorded outcomes.

### Recovery cases to resolve before sharing policy

| Caller | Exercise | Decision |
| --- | --- | --- |
| [Mail recovery](../../internal/platform/mail/recover/recover.go) | Change the delivery after remote preparation but before the locked check. Also inspect a delivery with only a remote source configured. | Preserve a reachable conflict separately from a temporary provider failure. Verify which preparation hook actually runs before changing the diagnostic reason. |
| [Payment recovery](../../examples/payments/recover/recover.go) | Compare a repeated decision, a new approval for an already settled payment and a new transition to success. Observe the report, decision journal, terminal facts and provider requests. | An `AlreadyApplied` response can describe an existing result. A new success must have the required provider evidence. Neither case may create a second charge. |

## Stage 3 Transport and identity

### T1 Share trust and connection setup

**Next, parallel with M2–M4.** Start with the shared trust initialization in [Booking](../../examples/booking/internal/app/server.go) and [Invitations](../../examples/invitations/internal/app/server.go). Move the common behavior to [Bearer identity](../../internal/platform/identity/bearer/). Each process owns its client, access decisions and cleanup.

* Compare the single-line secret readers in PostgreSQL, Redis, Resend and Payments. Share the file operation if regular files, one trailing newline, blank input, embedded line breaks and read failures have compatible semantics.
* Reuse CA loading only where policies match. Keep explicit choices about trust roots, certificate purpose, peer names and TLS requirements. Check [JetStream targets](../../internal/platform/jetstream/client.go) against [endpoint parsing](../../internal/platform/endpoint/endpoint.go) with actual deployment addresses.
* Agree on the method names accepted by [delegation](../../internal/platform/delegation/server.go) and [peer authorization](../../internal/platform/peer/server.go). Check both supported methods and malformed names at registration.

**Done** when both applications start with valid settings, reject the intended invalid inputs, distinguish invalid configuration from provider outage and close resources after partial startup. Review any change to accepted trust or address policy separately. A rollback must preserve the approved trust boundary.

### T2 Compare direct gRPC with zrpc

**Conditional migration after D4 and the tracing changes.** Compare both paths in isolation using the same contracts and build flags. A smaller binary justifies investigation. The decision depends on the work removed from clients and servers and the behavior below.

1. Trace which import brings server signal handling into clients. Test a separate client package with [Mail recovery](../../examples/invitations/events/mail/cmd/mail-recover/main.go). Preserve worker deadlines and the request caller's time reserve where each applies.
2. Run a direct gRPC client and server through RPC examples, both delegated portals, the mail source and its callers. Share the health protocol while keeping each service's readiness decision explicit.
3. If the comparison succeeds, migrate affected callers and remove the superseded path. Otherwise keep corrected zrpc and record the missing guarantee. Avoid a permanent transport selector.

| Check | Acceptance |
| --- | --- |
| Startup and shutdown | Occupied ports and unexpected serve errors produce a failing exit. Normal stop succeeds. Bound slow reads and drain in-flight work. |
| Identity and readiness | Exercise names and IP addresses, mTLS peer identity, method access, user delegation, missing dependencies and readiness recovery. |
| Time and load | Preserve reserves, cancellation, message limits and capacity until handlers exit. No implicit repeat of a write. Exercise D4 over the network. |
| Diagnostics | One completed span per observed call, expected statuses and metrics, traceparent isolation and preservation of unrelated outgoing metadata. |
| Adoption and release | Run [delegation adoption](../../tests/adoption/delegation_adoption_test.go), [event mail adoption](../../tests/adoption/event_mail_adoption_test.go), import checks and Linux builds. Inspect actual dependencies. Check overlapping client and server versions when rolling out independently. |

Retain the D4 correction if reverting the transport. Keep go-zero REST and goctl independent of this decision.

### T3 Keep HTTP assembly and application identity explicit

**Next where a caller needs the change.** Consolidate protected HTTP constructors after tracing routes and middleware. Keep request metadata separate from JSON, including generated inputs. Check authorized success, unsupported methods and body formats, size limits, timeout, cancellation, drain and invalid requests without mutation. Check which headers survive failed responses and whether rejected routes should consume admission capacity.

Decide what the [Booking browser application](../../examples/booking/site/server.go) promises. For a read-only surface, expose the intended reads. For a supported write, prove a successful booking through browser identity, action permission, browser request protection and the body limit. Changing a length limit alone cannot establish that contract.

**Done** when all entry points have explicit access and failure behavior, the generated contract still matches mounted routes and obsolete constructors have no remaining consumers. Roll back routes, middleware and configuration together.

## Stage 4 Database operations and replay

### B1 Make the connection owner visible

**Next after the relevant pgx changes.** Compare [Payments](../../examples/payments/internal/svc/service.go), [Orders cancellation](../../examples/messaging/orders/internal/repository/cancel.go), [Invitations](../../examples/invitations/internal/svc/postgres.go), [Notes](../../examples/notes/internal/notes/rename.go) and [Inventory](../../examples/inventory/internal/stock/reserve.go).

1. Follow lookup, replay, the write race and every early return. Identify when the pool can reuse the connection. Preserve early release before slow external work. Keep ownership explicit when handing the connection to [Write](../../internal/platform/postgres/transaction.go).
2. Compare the Payments receipt lookup through the pool with the bounded acquisition used for the write. Fix any unintended difference under contention. A repeated safe release alone does not establish a pool failure.
3. Compare a narrow acquisition and observation helper with existing [pool functions](../../internal/platform/postgres/pool.go). Keep native `pgx.Tx`, service budgets, atomic boundaries and public outcomes visible.

**Done** when a busy pool, cancellation during handoff, SQL failure, confirmed rollback, unknown commit and successful replay preserve the actual result. Verify the next operation can acquire a connection. Observe each phase once. Check grants, stored responses and the number of business rows and jobs. Restore the former callers together if ownership changes have to be reversed.

### B2 Decide how much of a write to share

**Conditional after B1.** Compare existing `Write`, the narrow B1 option and a combined write helper on complete operations. Include the callbacks, policies and tests needed by the caller.

* In Invitations, revoke access between lookup and write. A saved result must stay protected after revocation.
* In Booking and Payments, race identical and conflicting requests. Recover the original accepted response even after the underlying state changes.
* In Inventory, race the last unit and recover the winning row after rolling back to a savepoint. In Orders, retain early replay when the external dependency is unavailable.

**Adopt** a shared write operation only if it removes repeated decisions without hiding ownership, retaining a connection across unrelated calls or adding a new point of failure on a miss. Keep B1 if the alternative merely spreads policies across flags and callbacks. Share receipt encoding only when version handling and semantic comparison agree. Handle persisted format changes separately from Go API changes.

## Stage 5 Delivery recovery and compensation

### S1 Account for the last delivery attempt

**Required before promising recovery of cross-service mail.** Keep local delivery available without this work. Follow a lost publication acknowledgement and an exhausted consumer through to a durable effect or an operator decision.

1. Compare `InvitationCreated` decoding in [Audit](../../examples/invitations/events/audit/audit.go) and [Mail](../../examples/invitations/events/mail/subscriber/subscriber.go). Share the contract in the application where supported versions agree. Check conflicting content under one identity.
2. For Mail, connect [subscription registration and reconciliation](../../internal/platform/inbox/reconcile/reconcile.go) to the actual consumer. Specify generation, observation range, grants, available history and who runs the scan. Use the existing receipt and quarantine checks before redrive.
3. For the producer, define who may inspect and [repair a publication](../../internal/platform/outbox/repair/repair.go) after River exhausts its attempts. Exercise a growing stream and incomplete history. Distinguish invalid jobs, temporary database errors and authorization refusal.

**Done** when an operator can distinguish a confirmed effect, a known omission with a safe next action and insufficient evidence. [Redriving an event](../../examples/invitations/integration/inbox_mail_boundary_test.go) must never silently resume an uncertain email. Confirm delivery with [the real subscriber](../../examples/invitations/integration/event_mail_test.go). On rollback, preserve generation history, quarantine, decisions and obligations. Escalate gaps that cannot be proved from retained history.

Keep schema and query changes separate. Check readers, retained rows and restore paths before removing a column. Use the actual query plan and representative data before adding an index to the [subscriber lookup](../../examples/invitations/events/mail/subscriber/subscriber.go).

### S2 Share subscriber and relay startup where it pays

**Conditional after S1 and the relevant S3 callers.** Compare Audit, Event Mail and Inventory subscription lifecycles. Compare Orders and Payments publication workers separately. Share resource opening, access checks before the first pull, binding, drain and cleanup where the ordering matches. Leave contracts, routes, privileges, decoding and local effects with the application.

**Done** when partial startup releases every resource, failed authorization prevents intake, redelivery after lost ACK preserves a single effect and stop waits for admitted work. Keep separate assemblies where a shared one needs switches for each application. Restore former commands using the same queue and subscription identities if necessary.

### S3 Complete the Inventory and Payments Saga

**[P3.5](../roadmap.md#p3-demonstrate-distributed-patterns)** connects [Inventory](../../examples/inventory/README.md#inventory-and-payments-saga) and [Payments](../../examples/payments/README.md#payments-with-inventory-events) through Outbox and Inbox. Each service commits its own decision.

| Scenario | Durable result to inspect |
| --- | --- |
| Provider accepts the charge and the reply disappears | One charge, one verified fact and confirmation of the correct reservation. |
| Definitive decline and stop before release | A new process releases the intended reservation once. |
| Stop after release commits and before ACK | Redelivery does not restore a second unit. |
| Uncertainty outlives the payment deadline | Neither release nor confirmation follows from time alone. An operator can continue reconciliation. |
| An old result arrives after a new reservation takes the unit | The new reservation and remaining stock are unchanged. |
| The final release delivery is missed | Reconciliation detects the omission and controlled redrive completes the release. |

**Local verification.** [`TestInventoryPaymentsSaga`](../../examples/inventory/integration/saga_test.go) exercises automatic retry and restarts a worker after decline. The lost ACK case closes the connection after local commit and observes redelivery to a new subscriber. [`TestInventoryPaymentsSagaAdoption`](../../tests/adoption/saga_adoption_test.go) applies the copied migration commands and checks subscriber cleanup before process exit. Verify the product's actual payment gateway separately.

**Rollback.** Pause new event production first. Retain readers for stored events and job kinds. Reconcile unresolved payments and reservations. Reverting code must never trigger blanket release or another charge.

## Stage 6 External provider clients

### V1 Evaluate shared HTTP mechanics

**Conditional on matching guarantees.** Compare [Resend](../../internal/platform/mail/resend/client.go) and the [payment adapter](../../examples/payments/httpprovider/client.go) against native HTTP settings and the libraries already in use. Share only proven common setup, response limits and dispatch observations. A client write to a socket cannot establish provider acceptance.

| Injected condition | Required observation |
| --- | --- |
| Connection failure, redirect or timeout before dispatch | Count actual requests at the provider. Verify no hidden repeat or unintended redirect. |
| Acceptance followed by a lost reply | Mail checks its supported idempotency window, scope and content. Payments uses inquiry and verification before any permitted repeat. |
| Oversized, malformed or inconclusive response | Record an actionable result without inventing success or a definitive refusal. |

**Done** when both callers keep their distinct recovery decisions. Retain the existing adapters if a common client obscures those decisions. Preserve operation keys, provider scope and pending attempts when reverting transport changes.

## Stage 7 Independent adoption and handoff

### A1 Verify both ways of taking the library

**Start during integration for [P4.1](../roadmap.md#p4-prepare-the-backend-for-handoff).** Reuse the [copy guide](../development/README.md#use-a-pattern-in-a-product), [module checks](../../tests/fixtures/adoptiontest/modules.go) and existing adoption suite. Run the same operation and rule change in two fresh products. One takes all of `internal/platform`. The other takes selected packages with their dependencies and portable tests.

| Scope | Acceptance |
| --- | --- |
| Source and module | Build and test outside this checkout with no template dependency or local replacement. Account for extra modules retained by a full copy. Check that the selected copy carries its portable tests, including Payments. |
| Command and process | Inspect `go list -deps` and `go version -m`. Start from the product's own root and settings. Unused integrations must add no service, credentials or startup checks. |
| Test execution | Verify exact package and test names in nested runs, successful completion and the process exit code. A renamed, skipped or missing required test must fail the adoption check. |
| Shared correction | Apply one technical change within the product. Verify all participating callers, then port it independently with its regression test to another product. |

Keep host orchestration and in-container probes separate where they have different jobs. Share fixtures only where their failure behavior matches. Keep test-only identities, provider simulators and fault injection outside portable packages. No custom installer or new CI workflow is needed.

### A2 Repeat the product exercise and hand it over

**Finish for the selected product.** Repeat the [appointment service exercise](#build-a-small-appointment-service) under the original conditions. Show the before and after application code, decisions the library now owns, remaining manual work, dependencies and diagnostic steps. Explain why any remaining repeated technical work belongs to the caller. If another service owns delivery, repeat the relevant failure and repair path through S1.

Use the [P4 deliverables](../roadmap.md#p4-prepare-the-backend-for-handoff) to hand over the product. Verify the actual image, migration and access plan, observability and safe operator action. Identify which provider, ingress, restore and deployment claims still require the infrastructure owner. A fixture demonstrates local behavior. Live receipt requires evidence from the provider and recipient.

## Decisions to revisit

| Keep for now | Revisit when |
| --- | --- |
| One application Go module and ordinary imports | Real consumers require independent versioning or a release boundary that package separation cannot express. |
| go-zero REST, goctl and explicit command startup | A supported operation demonstrates that native configuration or a different implementation removes repeated failure handling at lower cost. |
| Existing identity provider setup | Another provider can exercise a complete sign-in, renewal, logout and access path. |
| Separate external effect policies, product migrations and service-owned compensation | A concrete second caller shares the entire decision, including stored evidence and recovery, and a common change is safer. |
| Temporary adoption exercise | A permanent example exposes a lifecycle, ownership or recovery failure the existing examples cannot demonstrate. |

## Completing a change

Follow [repository verification](../development/contributing.md#implementation-and-verification) and the [test plan](../../tests/README.md). Begin with the smallest check that observes the effect. Use `just check` for the Docker-free suite and `just test-integration` for disposable dependencies as appropriate. Record the revision, callers tested, actual result and remaining environment checks. Keep implementation, hosted results and deployment evidence distinct.

Remove superseded implementations with their callers. For a source-only change, revert the implementation and consumers together. For persisted state, first determine what was committed, which readers can still interpret it and what remains owed. Follow the [release and repair procedure](../operations/release.md#rollback-and-repair) before resuming writes.
