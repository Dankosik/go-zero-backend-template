# Source adoption task plan

[Implementation checklist](tasks.md) · [Readiness criteria](../../roadmap.md#when-a-capability-is-ready) · [Source ownership](../../decisions/003-distribution.md) · [Contribution rules](../../development/contributing.md)

An administrator invites a colleague. The same author can open the returned ID after a restart. If a response disappears, a permitted retry recovers the original decision. Later the winning transaction may also owe a local job or a publication.

## Choose a task

The [local verification](#local-verification) covers AD01–AD08. The two delivery examples make different promises. Choose one only when the product requires it. Provider acceptance and rollout remain with [P1.8](../../roadmap.md#p1-create-a-protected-resource) and [P2](../../roadmap.md#p2-deliver-an-email-and-reuse-the-components).

| Outcome | Scope | Required result before starting |
| --- | --- | --- |
| [AD01 · Choose the Invitations source](tasks.md#ad01-choose-the-invitations-source) | Guide | None |
| [AD02 · Choose a job or a publication](tasks.md#ad02-choose-a-job-or-a-publication) | Guide | None |
| [AD03 · Decide which PostgreSQL work repeats](tasks.md#ad03-decide-which-postgresql-work-repeats) | Research | None |
| [AD04 · Verify a caller once over HTTPS](tasks.md#ad04-verify-a-caller-once-over-https) | P1.1, P1.5, P1.6 integration | Existing trust, HTTP and membership contracts |
| [AD05 · Commit one authorized decision](tasks.md#ad05-commit-one-authorized-decision) | P1.7 | Existing verified actor, access rules and transaction contract |
| [AD06 · Prove the independent product](tasks.md#ad06-prove-the-independent-product) | P1.7 integration and P1.8 handoff | AD04 provides authenticated routes and resource ownership. AD05 provides one schema and replayable writer. |
| [AD07 · Persist local work](tasks.md#ad07-persist-local-work) | P2.1 when a local effect is required | AD05 identifies the winning write and its transaction. The product specifies the effect and when it becomes obsolete. |
| [AD08 · Publish to another service](tasks.md#ad08-publish-to-another-service) | P2.3–P2.5 when a subscriber is required | AD05 identifies the winning write and its transaction. Producer and subscriber agree on the event and the receiving effect. |

**Preferred order.** Review AD01 and AD02 together because both edit [Create a product](../../../README.md#create-a-product). AD03 can inform AD05 without blocking it or prescribing a new API. AD04 and AD05 can proceed independently against the existing actor contract. Agree on who opens the pool and who owns the membership query before integration. Finish AD06 on the combined revision. Start with AD07 for a local obligation. AD08 has no dependency on AD07. Require both only when the product promises both effects.

**Integration check for selected obligations.** Before closing AD07 or AD08, exercise the selected path from the independent POST in AD06. After a lost reply and an authorized retry, inspect one invitation, one saved decision and exactly one of each promised obligation. Force the last required enqueue to fail and observe none of those writes. Keep the product without delivery runnable on its original dependencies.

## Local verification

**21 December 2026.** The independent product checks at `792c8ed` ran on macOS arm64 with Go 1.27.5, Docker 29.8.2 and disposable PostgreSQL 18.7. The test drivers used `-race`. The independent Linux binaries did not. The following counts include subtests and parents. All named cases in these selections passed without skips.

| Selection | Observation |
| --- | --- |
| [AD01–AD02 · Copy and choose](../../development/README.md#take-the-protected-operation) | The fresh product from the guide passed 267 named race cases with cached modules and `GOPROXY=off`. The earlier tidied database copy needed the template JWT requirement to compile the identity tests. [Jobs](../../../internal/platform/jobs/README.md#enqueue-and-execute) and [Outbox](../../../internal/platform/outbox/README.md#service-author-experience) show the different role and source selections. |
| [AD03 · PostgreSQL research](postgres.md) | The original one-slot waits justified checking authorization budgets separately. Keep the existing transaction helpers. The measurements describe the baseline only. |
| [AD04–AD05 · Authentication and decisions](../../../tests/authorization.md) | The Invitations packages and the two optional delivery tests passed 116 named cases with `-tags=messaging -p=1` at `5632ab0`. After moving the command under `testdata` and strengthening the startup check, all ten command and app cases passed again. Repeating authentication or route registration in separate temporary copies failed the admission test. |
| [AD06 · Independent process](../../../tests/data.md#durable-invitations) | All 25 `TestInvitations` cases passed. The external probe rejected a disposable copy that omitted email from GET despite HTTP 200. Restoring the reader returned the expected representation. |
| [AD07 · Local dispatch](../../../tests/adoption/invitations/testdata/jobs/README.md) and [AD08 · Publication](../../../tests/adoption/invitations/testdata/events/README.md) | The three `TestInvitationObligations` cases passed. Each independent API rolled back a failed enqueue, then retained one matching obligation after reply loss and replay. The worker tests separately observed preparation or cancellation, a JetStream PubAck and one Inbox-backed audit row after redelivery. The relay test cancels after PubAck and advances the retry in disposable SQL. It measures no crash recovery interval. |

**P1.8 candidate.** The base module `example.org/team` ran at independent revision `ec107108f2ab162ba5bd60a511e77442e0b84069` with regenerated routes and a stricter address rule. These local SHA-256 values identify the same run.

| Input | SHA-256 |
| --- | --- |
| Linux arm64 API | `864a9f79482ceef814938cc337defe9921f832afb3ce0750867f22e5175da63b` |
| API image manifest | `a0252c99390a373e581b1487742e384c96465231a460a037a3cbeb5b93dfff56` |
| Settings | `cfe63aea7a9c0e145a65c80a9aa2c36644f9b4d34ab2525c45191fef68dfbd7e` |
| Linux amd64 migrator under emulation | `5c8e60dac0b70fb17e6b01f620ae6b300ead4ad8162cccb2203c0ff45565c2db` |
| Migration manifest | `dd373b17abf6c7a391c206d043e937d60e09b8872ed8c6f63250a400bb9de9bb` |

**Operate and recover.** Inspect the [safe phase, outcome, cause and pool state](../../../tests/integration/invitations_faults_test.go). A commit deadline can leave one durable decision. Reconcile under current rights using the original team, account, key and address. A grant failure withdraws readiness. Restore the required grant and verify a new request. Keep credentials, keys and addresses out of logs. Pause writes on uncertain history. The old file-identity binary cannot consume UUID receipts. Preserve applied SQL and pending work, repair forward, and reopen only with compatible readers and workers. A guide change can be reverted separately.

The test issuer, replacement of identical builds, local logs and single-node broker leave the target identity provider, mixed-version rollout, exported telemetry and replicated delivery unverified. No email was sent. The deployment owner still needs the [rollout exercise](../../roadmap.md#p1-create-a-protected-resource) and [Messaging qualification](../../../tests/messaging-release.md).

## Evidence behind the tasks

Review baseline on 21 December 2026 — [main at 6614b72](https://github.com/Dankosik/go-zero-backend-template/commit/6614b72bf9bebf88f03dae2b873a8a11919440de). [PR #201](https://github.com/Dankosik/go-zero-backend-template/pull/201) head `3f0cc4cc9049e9e8dd3fdfed14160c54f7f09f47` and [its squash](https://github.com/Dankosik/go-zero-backend-template/commit/2c5bd1d2f9f72c1faca4d8286efb33dd63a3f9ad) had identical trees. The review includes the later identity and authorization changes. Recheck the selected files and tests at the revision you adopt.

| Task | Local observation | What it leaves open |
| --- | --- | --- |
| AD01 | The HTTP selection with regenerated bindings passed 254 named cases with `-race` and contained no command. Adding `identity/*.go` after tidying a PostgreSQL selection resolved JWT v5.3.1 and jwkset v0.13.0. The package built but [its tests](../../../internal/platform/identity/bearer_test.go) failed to compile on `HeaderKeyID` and `HeaderType`. Changing only JWT to v5.4.0 restored 60/60. With both [template versions](../../../go.mod), the selection passed 266 named cases under `-race`. | Another product can resolve different versions. Test the actual selected graph. The ability to follow the guide unaided remains unmeasured. |
| AD03, AD04 | Three [protected HTTP checks](../../../tests/contract/protected_test.go) and 102 named [Invitations cases](../../../tests/authorization.md) passed separately. The HTTPS command supplies a file identity. The Bearer exercise mounts routes on loopback with a test issuer and a test writer. | A single HTTPS product with current membership and one serving pool. Pool contention during authorization has not been measured. |
| AD05 | On disposable PostgreSQL with both tables present, supplying `Invitations.Create` to `NewServiceContext` produced POST 201 then GET 404 for the same author. Counts in `app.invitation`, `app.invitations` and `app.request_receipt` were 1, 0, 0. With the original [test writer](../../../tests/adoption/invitations/internal/handler/authorization_test.go) they were 0, 1, 1 and GET returned 200. This experiment added the first table directly outside Goose. | Compatible Go signatures do not establish shared storage. The experiment tested query composition only. Neither migration history can simply be appended to the other. |
| AD05, AD06 | [Booking](../../../tests/adoption/testdata/booking/authorization_test.go) passed 21 named cases. The [independent Invitations build](../../../tests/integration/invitations_product_test.go) changed the email rule and passed 24 named cases including restart. Dropping email from the copied Get result passed the ordinary build and tests but failed `TestInvitationRead` on an HTTP 200 response. Restoring the code restored 24/24. | Booking uses the reservation itself as its decision. The database release fixture prevents duplicate inserts but cannot recover the saved reply. |
| AD02, AD07, AD08 | [Worker roles and River privileges](../../../tests/messaging/database/database_test.go), [publication rollback and confirmation](../../../tests/e2e/publication_test.go) and [process recovery](../../../tests/e2e/messaging_test.go) passed. The latter interrupted the relay after PubAck and aged the claim to exercise rescue. | No combined Invitations delivery run, measured rescue interval, production provider acceptance or [Messaging promotion](../../../tests/messaging-release.md). |

These observations came from isolated copies on macOS arm64 with Go 1.27.5, Docker 29.8.2 and PostgreSQL 18.7. Counts include named subtests. The release API ran on Linux arm64 and the migration job on Linux amd64 under emulation. Treat them as local controls only.

## Scope decisions for all tasks

* Keep shared policy in [internal/platform](../../../internal/platform/README.md) once per product. Keep SQL, business choices and orchestration with the owner. Use native pgx, ordinary Go and go-zero where useful. Preserve goctl, Buf and protoc. No installer, project generator, central SDK, copy synchronizer or parallel demo implementation.
* Use a focused integration test when it already exposes the caller, effect and failure. Use `services` when a command warrants its own settings, image and smoke checks, including storage when required. [Standalone and Quotes → Rates](../../../services/README.md) remain the first runnable examples.
* **Temporary PR #205 boundary (`tests/adoption/`):** Keep transferable application examples under `tests/adoption` and disposable commands or optional packages under `testdata` for PR #205 only, until a dedicated `examples/` reorganization moves them together with the repository tooling. Separate Go toolchain rules from changeable repository tooling:
  * **Go limitations:** Go `internal` visibility prevents moving a command or fixture outside its owning package tree without moving that tree together. Go wildcards (`./...`) skip `testdata` directories, so packages under `testdata` require explicit enumeration in [CI checks](../../../dev/ci.sh), [PR selection](../../../dev/pr_gate.py), [schema linting](../../../justfile) and [named cases](../../../dev/policy/messaging-tests.txt).
  * **Repository (`dev/repo` and verification) limitations:** [Discovery](../../../dev/repo/discover.go) and [image inputs](../../../dev/repo/context.go) treat `services/` as deployable targets requiring a `cmd/<owner>` primary command and reject unregistered `main` packages outside `testdata`. Current tooling also keys off `tests/adoption/` and `services/`: in a local check, moving Invitations into `services` tripped the missing primary command, moving it under `examples` caused [migration discovery](../../../dev/migrations.py) to miss its SQL, and editing `internal/svc/postgres.go` made the [main classifier](../../../dev/main_guard.py) select Data and Messaging at the current path, only images/security under `services` and none of these groups under `examples`. The dedicated `examples/` reorganization must update these `dev/repo` rules alongside [bindings](../../../dev/bindings.py), [named cases](../../../dev/verify.py), [PR selection](../../../dev/pr_gate.py) and [selection tests](../../../tests/verification/test_pr_gate.py).
* Leave the [Rates RPC exercise](../../../tests/adoption/invitations/internal/rpc/server.go) and [prebuilt test image](../../../tests/adoption/testdata/messaging/Dockerfile) where they are for PR #205. RPC is outside the PostgreSQL selection. Invitations, Notes and Messaging share the image recipe. Keep one maintained guide per choice and link to tested grant migrations.
* Reverse a guide change independently. For a running product, preserve applied SQL, access decisions, keys, receipts, pending jobs and compatible readers. Stop new writes if needed. [Roll back or repair forward](../../operations/release.md#rollback-and-repair) only after checking what the previous binary can safely read and complete.
