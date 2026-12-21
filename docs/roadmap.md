# Delivery roadmap

[Product vision](vision.md) · [Architecture](architecture/README.md) · [Decisions](decisions/README.md) · [Verification](../tests/README.md)

**Goal.** An agent can assemble a backend from tested technical implementations, write the business rules and hand it over for frontend integration and deployment. Use the same components in a single application or across services. Each product owns the source it takes.

## Delivery order

| Priority | Outcome | When to start |
| --- | --- | --- |
| [P0](#p0-repair-the-first-development-loop) | Reliable checks and runtime behavior | Implemented and exercised locally. Keep the checks for surviving guarantees. |
| [Simplification](#simplify-the-existing-template) | Independent source reuse without custom scaffolding or update machinery | Start now. Resolve this boundary before investing further in assembly tools. |
| [P1](#p1-create-a-protected-resource) | A client can sign in, create and read a protected resource and retry safely | Design alongside simplification. Use ordinary Go assembly from the first example. |
| [P2](#p2-deliver-an-email-and-reuse-the-components) | Durable work, reliable event delivery and a replaceable mail integration | Build the worker independently. Use P1’s transaction for required work. |
| [P3](#p3-demonstrate-distributed-patterns) | Minimal tests and examples for concurrency, uncertain outcomes and compensation | Add each case as its technical dependencies become available. |
| [P4](#p4-prepare-the-backend-for-handoff) | A tested, buildable backend with its operating contract | Include configuration and recovery with every capability. Verify them together at handoff. |

## Current state

* [Foundation](../tests/foundation.md) and [repository checks](../tests/repository.md) exercise HTTP, unary zrpc, generation, clean exports, images and a test-only artifact handoff. The [custom generator](../dev/README.md) and [component installer](../dev/component.md) still exist.
* [Data checks](../tests/data.md#local-qualification) cover disposable PostgreSQL, concurrent edits, schema changes and optional cache behavior.
* [Messaging](architecture/messaging/qualification.md) includes local jobs, publication, redelivery and recovery exercises. Some [technical callbacks](../dev/templates/product.md#add-a-durable-command) still require service code. [Promotion remains on hold](../tests/messaging-release.md).
* [Identity](../internal/platform/identity/README.md) and [mail delivery](../services/notifications/README.md) describe design work. The P1 and P2 scenarios below are targets.

Evidence applies to the revision and environment tested. Local checks, hosted CI and a verified deployment have different scopes.

## When a capability is ready

1. A real request or background job exercises the same server code that a product would ship. The test observes the effect and the caller’s result.
2. An agent can integrate the source into an edited product without rebuilding the technical mechanism or bringing unrelated infrastructure.
3. A representative failure produces a diagnosable outcome and a safe next action. A positive control still succeeds.
4. A second use changes the business rule while keeping the technical implementation. The package can be fixed once within a product.

## P0 Repair the first development loop

The [adoption checks](../tests/adoption/adoption_test.go), [PR gate tests](../tests/verification/test_pr_gate.py), [worker rehearsal](../tests/adoption/worker_recovery_test.go), [readiness checks](../tests/e2e/generated_readiness_test.go) and [Orders replay](../tests/e2e/messaging_test.go) document the local baseline.

The completed work covers [P0.1 first edits](roadmap/p0/01-first-edit.md), [P0.2 mixed changes](roadmap/p0/02-mixed-changes.md), [P0.3 worker recovery](roadmap/p0/03-river-workers.md), [P0.4 readiness](roadmap/p0/04-readiness.md) and [P0.5 tool selection](roadmap/p0/05-tool-selection.md). Keep the behavior checks that apply to the code we retain.

## Simplify the existing template

Apply the [source ownership decision](decisions/003-distribution.md) to existing mechanisms, including ones covered by tests. **The template has no backward compatibility requirement.**

**Planned work.** Start S01, S02 and S03 in parallel. S08 can follow S01. S04–S06 can move independently once their inputs are ready. S07 uses the worker wiring from S06. The tables list the results needed to finish each task. Group changes into PRs as appropriate.

Assess recovery and release scope early. Finish S11 once the relevant runtime checks exist. S09 and S10 retire the generator and its CI dependencies. S12 verifies the combined handoff.

### Reuse source and preserve behavior

| Task | Result | Inputs needed to finish |
| --- | --- | --- |
| [S01 · Direct source adoption](roadmap/simplification/01-source-adoption.md) | Build and change an independent HTTP backend without the original checkout. | Existing Standalone request and test. |
| [S02 · Standard contract tools](roadmap/simplification/02-contract-generation.md) | Regenerate HTTP, RPC and event outputs without custom service assembly. | Existing contracts and pinned tools. |
| [S03 · Command inventory](roadmap/simplification/03-command-inventory.md) | Identify commands, dependencies, worker lifetimes and migration roles without export metadata. | Actual binaries, imports, settings and probes. Agree on file ownership with S02. |
| [S04 · HTTP and RPC](roadmap/simplification/04-http-and-rpc.md) | Protect the first edit, readiness, cancellation and drain with direct tests. | S01 control, S02 bindings and S03 target selection. |
| [S05 · Data and cache](roadmap/simplification/05-data-and-cache.md) | Exercise PostgreSQL, migrations and optional Valkey without exported product variants. | S03 roles and build inputs, S02 if the example generates HTTP bindings. |
| [S06 · River workers](roadmap/simplification/06-river-workers.md) | Recover local work and publication with explicit registries and safe leadership. | S03 for the integrated worker and role checks. |
| [S07 · Event delivery](roadmap/simplification/07-event-delivery.md) | Prove rollback, redelivery and one local effect using ordinary application code. | S02 bindings, S03 images and S06 worker wiring. |

### Retire tooling and narrow operational scope

| Task | Result | Inputs needed to finish |
| --- | --- | --- |
| [S08 · Remove the installer](roadmap/simplification/08-remove-installer.md) | Port a selected fix without a patch protocol, updater or starter history. | S01 independent product. Can proceed alongside the fixture changes. |
| [S09 · Repository checks](roadmap/simplification/09-repository-checks.md) | Verify the actual repository without building a second checkout to validate template export. | S02–S03 tool and command owners and S04–S08 surviving checks. Preserve independent artifact checks. |
| [S10 · Remove the generator](roadmap/simplification/10-remove-generator.md) | Delete custom assembly, templates, metadata and their last callers. Repeat independent adoption. | S01–S09. Land tightly coupled CI and generator deletions together. |
| [S11 · Recovery scope](roadmap/simplification/11-recovery-scope.md) | Keep safe recovery for reachable failures. Retire obligations that belong to specific deployments. | Assess now. Use S05–S07 to prove surviving behavior before removing overlapping cases. |
| [S12 · Backend handoff](roadmap/simplification/12-backend-handoff.md) | Verify only the relevant artifacts and state what the infrastructure owner still needs to do. | S03 command inputs, S10’s final build and S11 recovery limits. |

### Integration and exit

Give one writer ownership of a shared file at a time, especially `justfile`, the test inventories, verification scripts and workflows. A change that moves a required test also moves its selection and result checks. Coordinate individual edits to those files even when runtime work is parallel. Use the [branch workflow](development/contributing.md#branches-and-parallel-agents).

The starting checks and paths describe [the inspected revision](https://github.com/Dankosik/go-zero-backend-template/tree/c6cbcab49f69fe2b5b956b327611997b6beb1a01). Verify current callers, including changes introduced in parallel. Use the [existing verification layers](../tests/README.md#test-ownership) and observe an actual failure and a working control for each retained guarantee. If a surviving check stops detecting the regression, restore its coverage before removing the old path.

**Exit.** Repeat S01 and the affected runtime, image and handoff checks on the combined tree. The independent product runs with its own inputs and standard tools. No required check depends on retired machinery. Document the evidence and any unverified claims. This stage does not implement P1 or authorize deployment.

## P1 Create a protected resource

Use **Invitations** as a small example of a protected write and read. The product owns account models, membership, invitation validity and business permissions.

Start P1.1, P1.3 and P1.5 together. Use those decisions in P1.2, P1.4 and P1.6. P1.7 needs the transaction boundary, transport contract and access policy. Include diagnostics from the beginning and check the whole path in P1.8.

| Task | Technical work | Acceptance |
| --- | --- | --- |
| **P1.1 Service runtime** | Define required settings, listeners, dependency addresses, trust, credentials, readiness and drain. Supply a [runtime contract](../deploy/README.md) for the infrastructure owner. | Start with valid settings, reject missing required trust, restart without losing accepted state and run an independent API without store credentials. |
| **P1.2 PostgreSQL** | Connect a pool to an edited API using shared setup, native pgx transactions, product SQL, [migrations and grants](decisions/011-postgres.md). | Verify a write after restart, role isolation and recovery from an incomplete migration. Repeat without an installer or unrelated code changes. |
| **P1.3 HTTP contracts** | Define client requests and [public errors](../api/foundation.md). Prefer native binding. Bound JSON writes and separate upload, execution and dependency failures. | Read by ID without a body. Invalid writes cause no mutation. Check 405 and Allow on parameterized routes. Preserve the operation test when regenerating bindings. |
| **P1.4 Service clients** | When a boundary requires RPC, connect typed clients by name. Own connection lifetime, cancellation and the time budget. | Stop each of two peers, change an address and recover. Distinguish mandatory and optional paths. No hidden local answer substitutes for a failed call. A monolith needs no RPC to call its own code. |
| **P1.5 Authentication** | Choose one application sign-in flow and provider under [ADR 004](decisions/004-contracts.md). Specify who owns enrollment when offered, account mapping, renewal and logout. | Exercise sign-in and a protected request. Reject an ID token as API access, expired credentials and the wrong issuer or audience. Verify logout, rotation and provider outage. A developer login command is outside scope. |
| **P1.6 Authorization** | Check current action and resource permissions. Distinguish service identity from delegated user access. | An administrator can invite a member. An outsider or unauthorized service cannot. After revocation a retry discloses no stored result. |
| **P1.7 Transaction and replay** | Commit the winning decision and [replay result](../internal/platform/idempotency/README.md) together. The product defines intent equality and uniqueness. | Race equal and conflicting requests. Lose a commit reply and retry on another instance. Recover one authorized outcome without repeating the write or unnecessary business lookup. |
| **P1.8 Diagnostics** | Correlate safe signals across access checks, calls, database work and replay. Respect [ADR 006](decisions/006-observability.md). | Distinguish refusal, slow write, peer failure and a committed result after a lost reply. Verify redaction on error paths. A collector outage cannot decide a transaction. |

**Exit.** The server handles the protected operation and a second use of its technical mechanisms. The frontend team has a concrete API contract. Record provider checks that remain open.

## P2 Deliver an email and reuse the components

Begin with one application and a durable job. Exercise the event path when an independent consumer owns delivery. Both paths use the same mail worker.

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

Use focused integration tests first. Add only the business steps needed to expose the failure. The [purchase scenarios](../services/README.md) are examples, with no requirement to build a shop, gateway or separate service per row.

| Task | Minimal scenario | What to observe |
| --- | --- | --- |
| **P3.1 Cache-aside** | Delay a fill and interrupt an optional [display cache](../internal/platform/cache/README.md). | Staleness and fallback traffic stay bounded. A stale value cannot authorize a purchase. |
| **P3.2 Idempotent transition** | Race a state transition against expiry and retry after losing a response. | One legal transition wins. The authorized retry recovers the saved decision. |
| **P3.3 Reservation** | Race two requests for one unit, then repeat a release. | Stock is neither oversold nor credited twice. A late release cannot undo confirmation. |
| **P3.4 Reconciliation** | Simulate a payment accepted before the reply disappears. | Restart inquiry under the original identity. A timeout alone causes neither a second charge nor premature release. |
| **P3.5 Saga** | Combine a reservation, simulated payment and [compensation](patterns/research/saga-choreography.md) after a definitive decline. | Interrupt compensation and resume it after restart. Observe one release. Check the successful path as a control. |

**Exit.** A runnable check detects a broken implementation of each promise. Reuse an existing fixture whenever it already demonstrates that result.

## P4 Prepare the backend for handoff

The [backend handoff](decisions/007-release.md) ends at the running server contract and application artifacts. A separate infrastructure repository owns deployment and operation.

| Task | Backend deliverable | Acceptance |
| --- | --- | --- |
| **P4.1 Independent adoption** | A product with its own code and tests. | Build, test and run without the original checkout, a custom assembly command or a central library release. |
| **P4.2 Schema and data** | Migration inputs, grants, verification queries and recovery guidance. | Rehearse a populated change and interruption. Identify safe rollback and forward repair using real product obligations. |
| **P4.3 Trust and providers** | Required inputs for identity, discovery, certificates and mail. | Exercise missing and incorrect inputs. Identify checks still requiring a configured environment or an approved account. |
| **P4.4 Operations** | Diagnostic signals, application dashboards, alert rules and instructions for retry or escalation. | An operator can locate a dependency failure, uncertain result or stalled job and determine the next safe action. |
| **P4.5 Artifact handoff** | Buildable images, configuration, client contracts, health checks and shutdown behavior. | Exercise the actual image. Record operating limits, unresolved dependencies and evidence required for deployment. |

**Exit.** An agent can hand the working backend to frontend and infrastructure owners. Measure elapsed time from brief to handoff. Report repeated infrastructure work, business logic and external setup delays separately. Verify production claims in the actual environment.

## Maintenance and experiments

Keep independent maintenance work scoped to a concrete failure. Verify check selection on mixed changes. Automate a revert only if the failed check can be reproduced and the proposed correction verified. Compare the full client and server path before replacing zrpc. Additional providers, orchestration, CDC or stronger recovery promises need an identified consumer or failure.

Use the [pattern catalog](patterns/README.md) to pick an example and the [verification plan](../tests/README.md) to choose the layer that can observe the effect.
