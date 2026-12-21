# Delivery roadmap

[Product vision](vision.md) · [Architecture](architecture/README.md) · [Decisions](decisions/README.md) · [Verification](../tests/README.md)

**Goal.** An agent can assemble a backend from tested technical implementations, write the business rules and hand it over for frontend integration and deployment. Use the same components in a single application or across services. Each product owns the source it takes.

## Delivery order

| Priority | Outcome | When to start |
| --- | --- | --- |
| [P0](#p0-repair-the-first-development-loop) | Reliable checks and runtime behavior | Implemented and exercised locally. Keep the checks for surviving guarantees. |
| [Simplification](#simplify-the-existing-template) | Independent source reuse without custom scaffolding or update machinery | S01–S12 implemented and [verified locally](#integration-and-exit). |
| [P1](#p1-create-a-protected-resource) | A client can sign in, create and read a protected resource and retry safely | Design alongside simplification. Use ordinary Go assembly from the first example. |
| [P2](#p2-deliver-an-email-and-reuse-the-components) | Durable work, reliable event delivery and a replaceable mail integration | Build the worker independently. Use P1’s transaction for required work. |
| [P3](#p3-demonstrate-distributed-patterns) | Minimal tests and examples for concurrency, uncertain outcomes and compensation | Add each case as its technical dependencies become available. |
| [P4](#p4-prepare-the-backend-for-handoff) | A tested, buildable backend with its operating contract | Include configuration and recovery with every capability. Verify them together at handoff. |

## Current state

* [Foundation](../tests/foundation.md) and [repository checks](../tests/repository.md) exercise HTTP, unary zrpc, [contract bindings](../dev/README.md), image probes and the [backend handoff](operations/release.md).
* [Data checks](../tests/data.md#services-and-dependencies) cover disposable PostgreSQL, concurrent edits, schema changes and optional cache behavior.
* [Messaging](architecture/messaging/qualification.md) includes local jobs, publication, redelivery and recovery exercises. Service owners supply [business decisions, registrations and grants](architecture/messaging/product.md). [Promotion remains on hold](../tests/messaging-release.md).
* The [Invitations HTTP example](../api/invitations.md) verifies Bearer access, team membership and current visibility in [local authorization checks](../tests/authorization.md). A separate [independent PostgreSQL product](../tests/data.md#durable-invitations) creates and reads durable records under test-only access. Combining the release path with authorized replay and verifying user delegation remain open.
* [Identity](../internal/platform/identity/README.md) implements Bearer access-token verification and browser sign-in with Keycloak and PostgreSQL (P1.5 A01–A08 verified locally below; target-environment acceptance and conditional RPC peer authentication remain open).
* [Mail delivery](../services/notifications/README.md) remains open.

Evidence applies to the revision and environment tested. Local checks, hosted CI and a verified deployment have different scopes.

## When a capability is ready

Judge [reuse in the next service](vision.md#design-for-the-next-service) alongside the behavior checks.

1. **Find and adopt.** From the guide, a new agent can locate the source, dependencies, configuration and working example. It is clear what to copy, what the product supplies and which pieces are test-only.
2. **Verify the effect.** A real request or job exercises the implementation the product takes. Check the caller’s result and the actual effect. A representative failure is diagnosable and has a safe next action. A positive control still succeeds.
3. **Change the business rule.** A second use keeps the same technical mechanism without introducing unrelated infrastructure. Identify any repeated technical decisions and explain why they remain with the caller.
4. **Locate the fix.** A correction to shared behavior has one implementation within the product. Verify it through the affected callers. Independent products can port it selectively.

Use existing callers and checks where possible. If only a fixture was exercised, state which parts of adoption or production use remain unverified.

The [source adoption tasks](architecture/adoption/README.md) separate guide changes from the remaining Invitations integration, PostgreSQL research and optional delivery paths. The [checklist](architecture/adoption/tasks.md) identifies the caller and the failure to exercise for each outcome.

## P0 Repair the first development loop

The [operation test](../services/standalone/internal/handler/operation_test.go), [PR gate tests](../tests/verification/test_pr_gate.py), [worker rehearsal](../tests/adoption/worker_recovery_test.go), [readiness checks](../tests/contract/foundation_test.go) and [Orders replay](../tests/e2e/messaging_test.go) document the local baseline.

The completed work covers [P0.1 first edits](roadmap/p0/01-first-edit.md), [P0.2 mixed changes](roadmap/p0/02-mixed-changes.md), [P0.3 worker recovery](roadmap/p0/03-river-workers.md), [P0.4 readiness](roadmap/p0/04-readiness.md) and [P0.5 tool selection](roadmap/p0/05-tool-selection.md). Keep the behavior checks that apply to the code we retain.

## Simplify the existing template

Apply the [source ownership decision](decisions/003-distribution.md) to existing mechanisms, including ones covered by tests. **The template has no backward compatibility requirement.**

The [original checklist](https://github.com/Dankosik/go-zero-backend-template/blob/3beb9adac128105c42d15b5507f4b24c1a3def1a/docs/roadmap.md#simplify-the-existing-template) records the starting mechanisms and dependencies. The task pages link to the current checks and retain the acceptance criteria. These changes do not implement P1 or authorize deployment.

### Reuse source and preserve behavior

| Task | Result | Where to check |
| --- | --- | --- |
| [S01 · Direct source adoption](roadmap/simplification/01-source-adoption.md) | Build and change an independent HTTP backend without the original checkout. | [Worked example](development/README.md#use-a-pattern-in-a-product) |
| [S02 · Standard contract tools](roadmap/simplification/02-contract-generation.md) | Regenerate HTTP, RPC and event outputs without custom service assembly. | [Binding tests](../tests/compatibility/test_bindings.py) |
| [S03 · Command inventory](roadmap/simplification/03-command-inventory.md) | Identify commands, dependencies, worker lifetimes and migration roles without export metadata. | [Discovery and builds](../dev/repo) |
| [S04 · HTTP and RPC](roadmap/simplification/04-http-and-rpc.md) | Protect the first edit, readiness, cancellation and drain with direct tests. | [Foundation](../tests/foundation.md) |
| [S05 · Data and cache](roadmap/simplification/05-data-and-cache.md) | Exercise PostgreSQL, migrations and optional Valkey without exported product variants. | [Data](../tests/data.md) |
| [S06 · River workers](roadmap/simplification/06-river-workers.md) | Recover local work and publication with explicit registries and safe leadership. | [Worker recovery](../tests/adoption/worker_recovery_test.go) |
| [S07 · Event delivery](roadmap/simplification/07-event-delivery.md) | Prove rollback, redelivery and one local effect using ordinary application code. | [Messaging processes](../tests/e2e/README.md) |

### Retire tooling and narrow operational scope

| Task | Result | Where to check |
| --- | --- | --- |
| [S08 · Remove the installer](roadmap/simplification/08-remove-installer.md) | Port a selected fix without a patch protocol, updater or starter history. | [Selective change](development/README.md#port-a-fix) |
| [S09 · Repository checks](roadmap/simplification/09-repository-checks.md) | Verify the actual repository without building a second checkout to validate template export. | [Repository workflows](../.github/workflows/README.md) |
| [S10 · Remove the generator](roadmap/simplification/10-remove-generator.md) | Delete custom assembly, templates, metadata and their last callers. Repeat independent adoption. | [File ownership](../dev/README.md#file-ownership) |
| [S11 · Recovery scope](roadmap/simplification/11-recovery-scope.md) | Keep safe recovery for reachable failures. Retire obligations that belong to specific deployments. | [Recovery](operations/restore.md) and [release limits](../tests/messaging-release.md) |
| [S12 · Backend handoff](roadmap/simplification/12-backend-handoff.md) | Verify only the relevant artifacts and state what the infrastructure owner still needs to do. | [Backend handoff](operations/release.md) |

### Integration and exit

**Local verification, 21 December 2026.** On macOS arm64 with Go 1.27.5, both `just verify-change` and `just pr` passed on `642a98a241104ed9a7fa688ea64646fe856f4d98` against `2e42f1538766c0c9a869ac503a95ee1738662310`. The latter includes the runtime changes in PR #193. Two regeneration passes left the checkout clean. The full run recorded the following [named results](../dev/policy) with no skipped cases.

| Scope | Observed outcome |
| --- | --- |
| Source and processes | 278 ordinary and 278 race-instrumented passes, 8 smoke-helper passes and 32 process passes in each mode. The service and process checks caught the wrong multiplier, a missing peer and a dropped required result. |
| Data | 50 passes on disposable PostgreSQL and Valkey. The successor kept the same public fields on a cache miss and a hit after adding a database column. A lost commit reply remained recoverable by the original operation key. |
| Messaging | 263 passes across 29 packages, including all 155 required results. Missing grants stopped the expiry worker before its first claim. Both leader roles rescued retained work. The test aged abandoned claims by two minutes to exercise rescue. |
| Handoff | All three Linux amd64 images passed the scans, runtime checks and evidence reader. A separate `just verify-images standalone/standalone` produced the same executable hash and manifest with only Standalone selected. Changing the hash or assigning an application database role to that smoke result failed verification. |

**Independent adoption.** The [worked example](development/README.md#use-a-pattern-in-a-product) ran as `example.org/calibrate` with checkout and source archive reads denied, workspace discovery disabled and no local replacement. It used existing Go caches. The original assertion caught 15 instead of 10. Native regeneration restored missing bindings twice and preserved the edited rule, test and listener. The compiled service returned 10 for 5, rejected invalid input and exited cleanly on SIGINT and SIGTERM. The macOS `go run` wrapper returned 1 on Ctrl-C. A separate selective decoder fix preserved the product’s rule, settings and applied SQL.

**Limits.** An earlier concurrent run on the prior base failed publication inspection and relay shutdown. Both passed on the combined revision. The cause was not isolated. Cross-platform Docker checks provide local evidence only. Hosted checks, native Linux execution, actual deployment, provider acceptance and recovery objectives remain unverified. [Messaging promotion remains on hold](../tests/messaging-release.md).

## P1 Create a protected resource

Use [Invitations](../api/invitations.md) as a small example of a protected write and read. The product owns account models, membership, invitation validity and business permissions.

P1.1 has a [locally exercised runtime](../tests/foundation.md#protected-runtime) and [operating contract](operations/README.md#protected-service-runtime). P1.2 connects the P1.3 routes to native pgx transactions. An [edited product](../tests/data.md#independent-build-observed-on-2026-12-21) exercised the packaged migrator, restricted grants and retrieval after process and database restarts. [Notes](../tests/data.md#schema-upgrade-rehearsal) exercises populated expansion and interruption. P1.7 still needs current access policy, one durable winner and authorized replay.

| Task | Technical work | Acceptance |
| --- | --- | --- |
| **P1.1 Service runtime** | [Settings, listeners and transport trust](decisions/foundation.md), operation checks, drain and [handoff](operations/README.md#protected-service-runtime). | Start with valid settings, reject missing required trust, restart without losing accepted state and run an independent API without store credentials. |
| **P1.2 PostgreSQL** | Connect a pool to an edited API using shared setup, native pgx transactions, product SQL, [migrations and grants](decisions/011-postgres.md). | Verify a write after restart, role isolation and recovery from an incomplete migration. Repeat without an installer or unrelated code changes. |
| **P1.3 HTTP contracts** | Define client requests and [public errors](../api/foundation.md). Prefer native binding. Bound JSON writes and separate upload, execution and dependency failures. | Read by ID without a body. Invalid writes cause no mutation. Check 405 and Allow on parameterized routes. Preserve the operation test when regenerating bindings. |
| **P1.4 Service clients** | [Named unary clients](architecture/service-clients/README.md) and a [two-operation example](../tests/adoption/testdata/messaging/clients/README.md). | [Local checks](../tests/foundation.md#named-service-clients) exercised address changes, separate outages, cancellation, drain and independent adoption. The [five-command image check](architecture/service-clients/tasks.md#c05--verify-the-entire-image-group-and-its-recovery) passed locally on Linux amd64 images under emulation. |
| **P1.5 Authentication** | Choose one application sign-in flow and provider under [ADR 004](decisions/004-contracts.md). Specify who owns enrollment when offered, account mapping, renewal and logout. | Exercise sign-in and a protected request. Reject an ID token as API access, expired credentials and the wrong issuer or audience. Verify logout, rotation and provider outage. A developer login command is outside scope. |
| **P1.6 Authorization** | [Local example and checks](../tests/authorization.md) cover action, object and method permissions. Integration with the P1.7 writer and positive network delegation remain open. | An administrator can invite a member. An outsider or unauthorized service cannot. After revocation a retry discloses no stored result. |
| **P1.7 Transaction and replay** | Commit the winning decision and [replay result](../internal/platform/idempotency/README.md) together. The product defines intent equality and uniqueness. | Race equal and conflicting requests. Lose a commit reply and retry on another instance. Recover one authorized outcome without repeating the write or unnecessary business lookup. |
| **P1.8 Diagnostics** | Correlate safe signals across access checks, calls, database work and replay. Respect [ADR 006](decisions/006-observability.md). | Distinguish refusal, slow write, peer failure and a committed result after a lost reply. Verify redaction on error paths. A collector outage cannot decide a transaction. |

**Exit.** The server handles the protected operation and a second use of its technical mechanisms. The frontend team has a concrete API contract. Record provider checks that remain open.

**P1.8 rollout exercise, pending Invitations.** Use real predecessor and candidate binaries after P1.2, P1.3 and P1.5–P1.7, including P1.4 when selected. Keep v1 serving A during invalid v2 trust. Verify fresh credentials, access to A and pool totals during overlap. Hold B on v1, retire it, refuse new work there and read A on v2. Independently confirm B, lose its reply and recover the same authorized result on v2. Repeat before commit. Require one B and one durable decision. Revoke access to both reads and replays. Prove [compatible rollback or forward repair](operations/release.md#rollback-and-repair).

### P1.5 local verification

**Local verification, 21 December 2026.** On macOS arm64 with Go 1.27.5, PostgreSQL 18.7, Keycloak 26.8.3 and Chrome 159.0.8154.113, P1.5 tasks A01–A08 passed on `codex/p15-auth` merged against `origin/main` `2c5bd1d`:

* **Database-free repository gates (`just test`, `dev/verify.py test plain/source`)**: 436 named passes across 29 packages in both `ordinary` and `-race`, plus 9 `smoke` probe passes, 75 `foundation` process/contract passes, and 8 untagged adoption unit passes across `invitations` and `booking` (0 failures, 0 skipped).
* **PostgreSQL authentication suite (`-tags=auth -race -count=1`)**: 209 named passes with 0 failures and 0 skipped tests across 5 packages (`60` in `internal/platform/identity`, `53` in `internal/platform/identity/browser`, `81` in `tests/authentication`, `7` in `tests/adoption/testdata/invitations` and `8` in `tests/adoption/testdata/booking`); missing `P15_DATABASE_URL` fails loudly instead of skipping.
* **Real Keycloak and Chrome (`-tags=keycloak -race`)**: `TestKeycloak` passed across two Invitations instances, verifying cross-site `Lax` binding and `Strict` `__Host-session` cookies, instance rebuild, local versus confirmed SSO logout across two clients, administrator back-channel logout racing a held refresh response, and live RS256 key overlap, JWKS outage and retirement.
* **Regeneration and independent adoption**: `tests/adoption/testdata/invitations/generate.sh` produced zero diff. Copying into an external `example.org/booking` module without local replacements or Invitations dependencies (with Bearer-only `internal/platform/identity` free of `oauth2`, `pgx`, `go-oidc`, `go-jose` and `keyfunc`) passed `go build`, `go vet`, 186 untagged `-race` tests and 236 `-tags=auth -race` tests across 7 packages (0 skipped).
* **Static and security**: `gofmt`, `go vet`, `golangci-lint` (default, `-tags=auth` and `-tags=keycloak`), `go mod verify`, `dev/repo boundaries`, `shellcheck`, `actionlint`, `zizmor`, `lychee`, `test_pr_gate.py`, `gitleaks` and `govulncheck` passed with zero findings.

**Limits.** These results cover local verification of the single-application path. Conditional inter-service RPC peer authentication (`R01`) was out of scope for the monolith path. Target-environment acceptance (production issuer/realm versions, real TLS/ingress routing, telemetry export, key rotation windows, backup restore and rollback) remains open for the deployment owner.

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
