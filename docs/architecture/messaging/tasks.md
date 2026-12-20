# Stage 4 — Messaging tasks

[Architecture](README.md) · [14-PR plan and rollback](implementation.md) · [Decision record](review.md) · [Failure matrix](failures.md) · [Acceptance and release](verification.md)

The [local qualification record](qualification.md) gives the tested revisions, interventions, controls and observed results. A check mark applies to the local template scope. See the [release decision](../../../tests/messaging-release.md) before relying on a deployed guarantee.

Each checkbox is one verifiable outcome. PR numbers group related changes for review. **Requires** names the inputs needed to finish a task. Other ordering is a preference. Start with M01, then prioritize M02–M05 for the first brokerless result. M07 and M09 can proceed independently after M01. A task may share a PR with its prerequisites.

Use the [Stage 3 baseline](baseline.md) and check the current main implementation before editing. Keep the guide available with the task. Use the actual target revision for source changes. Follow the [product instructions](../../../dev/templates/product.md#add-a-durable-command) and [local checks](../../../tests/messaging.md) for the implemented interfaces.

For each task, include the owning code, documentation and observable regression together. Record the tested revision, environment, intervention, positive control and observed result before checking the box. Inspect durable state through a fresh connection and the next caller's response. Keep ordinary Go tests independent of Docker. Use isolated real processes for transaction, broker and failure claims. Keep test barriers, shop services and synthetic principals out of product exports. Follow the [decision record](review.md#rejected-approaches) when evaluating alternatives.

## PR 1 · Contracts and verification

- [x] **M01 · Give every promise an owner and a counterexample.** See the [acceptance boundaries](ownership.md) and [review evidence](qualification.md#contract-review). Reconcile the [decision owners](implementation.md#decision-owners) with the current ADRs, [HTTP outcomes](draft.md#http-outcomes-for-orders), [wire profile](contracts.md), [recovery](recovery.md) and [repository tests](https://github.com/Dankosik/go-zero-backend-template/blob/acce010/tests/README.md). Preserve ADR 005 over 002 and keep roadmap status evidence-based.
  - **Requires** the current owner documents and implementation only.
  - **Accept** when each transition from client key to ACK identifies what committed, what can repeat, who repairs it and which disposable, CI or owner check can disprove the promise. Distinguish proposals from approved decisions. Record unresolved measurements against the tasks below.

## PR 2 · Database roles

- [x] **M02 · Run a worker under its own verified login.** Extend `deploy/postgres.sql` or selected worker provisioning, `internal/platform/postgres`, migration admission and the disposable probe together. Declare runtime roles per owner. Update `privateHistory` so it does not look up an undeclared app login. Preserve TLS, target, ownership and journal protections.
  - **Requires** M01's [owner and role contract](postgres.md#validate-the-selected-roles).
  - **Accept** Orders with separate app, worker and migrator credentials and Audit with worker and migrator only. Deny a missing required role, swapped login, inherited privilege, runtime DDL, journal and cross-owner access. Preserve all four Data profiles.

## PR 3 · River schema and permissions

- [x] **M03 · Apply and resume River migrations under the executing session's lock.** Integrate pinned River OSS and matching riverpgxv5 with `dev/migrate` and `dev/migrations.py`. Bind the release to ordered hashes, line, module, target and role set. Admit initial history and file list together, then apply River before dependent Goose SQL. Preserve per-version commits, existing history and `verify.sql`.
  - **Requires** M02's verified migrator and declared login set.
  - **Accept** a clean database, populated Stage 3 upgrade and repeat. Observe backend PID and lock ownership. Interrupt bootstrap, versions 004–006 and the interval after the River commit. Prove a second migrator cannot overlap protected DDL and a lost session cannot continue. Resume only the approved prefix. Reject drift and downgrade.
  - **Decision** qualify the [shared-session approach](postgres.md#first-integration-experiment) first. If it cannot meet the contract, evaluate supported SQL export with Goose as the sole history. Do not mix the two paths or automate Down.

- [x] **M04 · Prove the least privileges for enqueue and maintenance.** Write owner migrations and postconditions against the actual final River objects. Exercise the normal InsertTx path and worker claim, completion, scheduling, leadership, rescue and cleanup under the selected roles.
  - **Requires** M03's pinned final schema and repeatable upgrade.
  - **Accept** successful enqueue without API DELETE or DDL, with controls for sequence, function, SELECT and column UPDATE privileges. Verify payload and state rewrites fail under the API role. Omit the removed `river_job_notify()` function. Demonstrate maintenance without implicit administrative grants after upgrade.
  - **Decision** if the required `UPDATE(kind)` authority exceeds the owner's trust policy, resolve that constraint before exposing enqueue. Qualify the [restricted reindex policy](postgres.md#candidate-enqueue-permissions).

## PR 4 · Brokerless jobs

- [x] **M05 · Expire a draft once after downtime.** Use `internal/platform/jobs` and a disposable service with go-zero ServiceContext. Save the draft, deadline and scheduled `DraftExpiryCheck` on one pgx.Tx. Check authoritative time, state and revision and complete the job with the local effect using JobCompleteTx. Keep NATS absent.
  - **Requires** M04's working enqueue and worker roles.
  - **Accept** rollback leaves neither obligation nor mutation. Stop all processes, restart after the deadline and observe one transition. Pause an old claim across extension and cancellation. The obsolete claim cannot expire the draft, and the replacement covers the new deadline. Check early execution, lost completion reply and termination during work. Preserve the [placement deadline rule](jobs.md#draft-expiry) for Stage 5.

- [x] **M06 · Keep scheduled and exhausted work recoverable through leader turnover.** Register all retained kinds on eligible leaders, exclude partial registries, set finite timeouts and longer rescue thresholds, and disable automatic removal of discarded and cancelled jobs. Keep disposable ticks separate from durable obligations.
  - **Requires** M05's working worker process and scheduled job.
  - **Accept** turnover resumes old scheduled and stuck jobs. Kill a claimant on its final attempt before Work and verify the retained record independently of the effect. Run cleanup and confirm unresolved jobs survive. If a kind uses snooze, demonstrate bounded age and count across restarts. See [River failure cases](jobs.md#three-failures-to-reproduce).

## PR 5 · Event contracts

- [x] **M07 · Generate event bindings without disturbing RPC or user files.** Extend Buf inputs, `dev/generator/render.go`, command discovery and `dev/contracts.py` snapshots, ownership and compatibility checks. Keep the shop schema in an adoption fixture. Generate its bindings in the disposable product.
  - **Requires** M01's producer ownership and [schema conventions](contracts.md#first-wire-fixture).
  - **Accept** two clean renders agree. Edited scaffolds and RPC bindings survive. An event-only diff is detected on the actual base and tested trees. Incompatible changes and silent removal of supported contracts fail. Products without event history remain valid.

- [x] **M08 · Preserve event identity and exact wire evidence.** Implement the binary CloudEvents mapping and historical fixtures under `tests/compatibility/events/`. Emit UTC microseconds, retain raw time, and validate subject, source, type, schema, entity, revision and identical UUIDv7 values in `ce-id` and `Nats-Msg-Id`. Keep trace context out of equality.
  - **Requires** M07's typed payload and binding generation.
  - **Accept** original Protobuf bytes and multivalue headers round-trip. Equal legacy nanosecond deliveries match. A changed timestamp spelling conflicts even when SQL time agrees. Challenge ambiguous casing, repeated headers, escaping, missing versus zero, malformed data and unsupported versions against [retained examples](verification.md#persisted-compatibility-fixtures).

## PR 6 · JetStream resources and client

- [x] **M09 · Exchange confirmed messages with scoped identities.** Pin the server, CLI and nats.go client. Add isolated TLS provisioning in `deploy/` and native connection policy in `internal/platform/jetstream`. Configure file-backed Limits, DiscardNew, bounded history, durable explicit-ACK pull, distinct reply prefixes, advisory capture and restricted recovery reads.
  - **Requires** M01's [transport and access contract](delivery.md#deployment-owned-stream-and-access). Transport fixtures suffice before Orders exists.
  - **Accept** PubAck, named pull, DoubleAck, reconnect, authorized lookup and independent subscriber progress. Deny the wrong stream, reply prefix, unauthorized subjects and runtime provisioning. Reject inconsistent effective BackOff, MaxDeliver and buffering settings. Fill the stream and demonstrate rejection while earlier messages remain readable before expiry.

## PR 7 · Transactional producer

- [x] **M10 · Save the winning business decision and immutable publication on one transaction.** Implement `internal/platform/outbox` separately from the relay. Extend the disposable draft adapter with scoped request uniqueness, a versioned historical result and a saved destination, subject, immutable attributes, event ID, base64 bytes and digest. Pass the winning pgx.Tx to every write. Pin publication and expiry arguments under `tests/compatibility/jobs/`.
  - **Requires** M05's draft and local transaction, M08's validated wire format. Qualify the new kind against M06's leader rules before enabling writers.
  - **Accept** equal and conflicting overlapping inserts produce one draft, one receipt and one publication obligation. Count optional expiry separately. A loser reads the winner in a subsequent Read Committed statement. Encoding, domain or enqueue failure leaves no partial result. A lost commit reply reconciles through the original key on the primary. API imports no NATS or worker implementation.

- [x] **M11 · Serve safe replay through mounted Orders when Catalog is offline.** Use the [Orders contract](draft.md#http-outcomes-for-orders) in the strict REST handler and service logic. Check authorization and the saved intent before a new-work quota or peer call. Check authoritative price outside the write transaction with a persistence reserve. Keep the route available for authorized replay.
  - **Requires** M10's atomic receipt and winner selection.
  - **Accept** race two replicas. A saved 201 preserves business values after edits or expiry and makes zero extra peer calls. New work fails within budget during outage. Exercise malformed and repeated keys, revoked access, 422 mismatch, distinct 409 codes, unbound stale-price refusal, 500 `outcome_unknown` and a proven pre-commit timeout. Preserve Notes behavior.

## PR 8 · Publication relay

- [x] **M12 · Publish an outstanding obligation after broker recovery.** Run `orders/orders-worker` on a bounded publication queue in `internal/platform/outbox/relay`. Validate the saved destination and immutable binding. Publish outside SQL with bounded synchronous attempts owned by River. Complete only on valid confirmation from the expected stream with positive sequence.
  - **Requires** M06's retry and leader policy, M09's broker and ACLs, M10's retained job.
  - **Accept** withhold PubAck, then kill the relay after PubAck before completion. Observe rescue and identical bytes and ID inside and beyond the duplicate window. Changing defaults cannot redirect old work. Revoked destination authority holds it. Demonstrate bounded drain and restart with the original obligation.

## PR 9 · Transactional subscriber

- [x] **M13 · Commit Audit once per logical subscriber.** Add the independent Audit migration and pull worker. Insert the unique `(logical_consumer, event_id)` receipt with the audit mutation in one pgx.Tx. On conflict read in a new statement, compare all immutable fields and original digest, and withhold acknowledgement on uncertain outcome. Keep plain Audit independent of River.
  - **Requires** M02's worker-only database, M08's wire examples and M09's durable subscription. A controlled publisher can supply the events.
  - **Accept** concurrent duplicates, multiple stream sequences, process death before COMMIT, lost COMMIT reply, death after COMMIT before ACK and lost ACK all converge to one local mutation. A second logical subscription applies its own effect. Verify actual redelivery and post-commit acknowledgement. Leave invalid deliveries recoverable until M14.

- [x] **M14 · Transfer failed deliveries into durable quarantine.** Classify permanent, transient, incompatible and conflicting deliveries. Preserve original bytes, all exposed header values, safe reasons and a nullable event ID. Deduplicate physical evidence by logical subscriber, stream generation and sequence. Commit the copy before Term. Use delayed NAK for known transient failures.
  - **Requires** M13's committed identity comparison and subscriber transaction.
  - **Accept** conflicting bodies or attributes preserve the winning decision. Malformed deliveries survive without a usable ID. A failed or uncertain copy commit prevents terminal acknowledgement. A repeated capture is safe and a recreated stream can reuse a sequence. Check a fresh valid event still progresses.

## PR 10 · Follow-up, exhaustion and recovery

- [x] **M15 · Deliver a mandatory continuation and repair a revision gap.** Use a separate stateful fixture selecting Inbox and Outbox. Commit the receipt, allowed transition and follow-up InsertTx together. Save an out-of-order event durably before ACK, separately from applied receipts. Keep Audit append-only.
  - **Requires** M13's transactional handler, M10's enqueue and M12's relay to observe the emitted result.
  - **Accept** a failed follow-up rolls back the effect and receipt. After restart the missing predecessor unblocks its successor exactly once while other entities progress. Reject contradictory transitions and prove duplicate delivery creates no second continuation. Follow [revision semantics](contracts.md#out-of-order-delivery).

- [x] **M16 · Locate missing work with the consumer stopped.** Add an independently runnable `audit/audit-reconcile`. Inspect advisories and scan the retained subscription range to a fixed LastSeq outside SQL transactions. Persist subscription start, generation, filter, coverage and unresolved ranges. Recheck FirstSeq and generation before completing each pass.
  - **Requires** M09's history access, M13's receipts and M14's durable capture.
  - **Accept** delay sequence 1, exhaust sequence 2 and lose its advisory. Capture 2 before expiry with AckFloor stalled. Exercise a late commit, a duplicate under a new sequence, filtered subjects, expiry during lookup, a new generation and repeated passes. Observe [unverified ranges](recovery.md#unverified-history) and alerts without inventing lost effects.

- [x] **M17 · Redrive one subscriber's case safely after interruption.** Add restricted inspection, authorization, attempt history and explicit disposition. Persist an attempt ID and consumed budget before dispatch. Close the case in the same transaction as the matching local outcome and required continuation. Record known rollback separately and reconcile unknown commits. Never automatically replay malformed or conflicting evidence.
  - **Requires** M14's cases and M15's verifiable follow-up path. Use the same [Inbox and recovery contract](recovery.md#controlled-redrive).
  - **Accept** race two operators, kill after admission, after rollback before failure recording, and after commit before reply. Each start consumes its budget once. A stale completion cannot reopen a resolved case. A canary redrive keeps the original ID and bytes, touches only the selected subscriber and creates no second effect. A discard retains actor, reason and dependent outcomes.

- [x] **M18 · Repair exhausted producer jobs without inventing another event.** Add authorized investigation and an auditable retry or disposition for retained discarded and cancelled jobs. Verify the business decision first. Use JobRetryTx for eligible retries with the decision record. Prevent routine cancellation of required publications.
  - **Requires** M06's retained exhausted jobs and M12's confirmation path.
  - **Accept** distinguish death before Work from death after acceptance with the same exhausted state. Deny unauthorized and ineligible retries. Interruption cannot leave an unaudited retry. Retry the original binding and show retained evidence for explicitly closed cases.

## PR 11 · Process and failure qualification

- [x] **M19 · Prove the full offline draft-to-audit scenario.** Build the [13-step rehearsal](verification.md#decisive-end-to-end-rehearsal) in a disposable adoption product with independent processes, two owner databases, test-only barriers and fresh verification connections. Use fixture wiring before public export flags exist.
  - **Requires** M11's mounted API, M12's relay, M13's Audit, M15's continuation and M16–M18's recovery paths.
  - **Accept** observe the original request, receipt, obligation, confirmed stream entry, unfinished relay, actual repeated delivery, single audit effect and independent second subscriber. Include both sides of COMMIT and PubAck, lost replies and duplicates outside the window. Prove Solo still serves with all stores stopped.

- [x] **M20 · Keep replay usable under pressure and reopen safely.** Implement [bounded demand and capacity signals](operations.md#decide-when-to-reopen) per owner. Include actual disk and WAL, sample freshness, dedicated connections, old and new replicas, scheduled work, recovery margin and oldest unresolved age. Close new admissions before mutation, use hysteresis and pace catch-up.
  - **Requires** M11's separate replay path, M12's real publication backlog and M16's coverage and age signals.
  - **Accept** fill the stream, lose a probe, grow WAL independently and drain without shrinking allocated pages. Measure useful replay and neighbor replies, rejected new work, distinct completions and decreasing oldest age. Verify gradual reopening and a successful new commit.
  - **Decision** derive thresholds and scan frequency from measured workload and outage targets. Revisit indexing or incremental scanning only if measured cost threatens the supported window.

- [x] **M21 · Stop workers without losing buffered work or leaking data.** Coordinate admission and in-flight registration, stop acquisition, join admitted work and observe NATS connection closure before releasing dependencies. Carry safe correlation from the first request and link subsequent attempts. Expose bounded job, subscriber, recovery and pressure signals.
  - **Requires** M05's local executor, M12's relay, M13's callbacks and M16's independent last-attempt recovery.
  - **Accept** exercise startup failure, early SIGTERM, a full buffer including the final delivery, timeout escalation, SIGKILL and rolling overlap. No late business admission or access to closed dependencies. Show successful drain or recoverable forced exit. Inspect logs, errors, traces and evidence for secret markers including 404, overload and exporter failures. Verify signals remain optional for commits.

## PR 12 · Clean product export

- [x] **M22 · Generate only the selected capabilities and commands.** Extend `dev/generator`, `dev/internal/profile` and `dev/repo`. Resolve PostgreSQL, idempotency, jobs, Outbox and Inbox assets independently of cache. Add `add-worker` for an existing owner, ticker and durable modes, separate configuration, recovery tooling and editable scaffolds. Enforce [command boundaries](product.md#check-the-command-boundary) in the actual import graph.
  - **Requires** M05's jobs, M11's API, M12's relay, M13–M15's subscriber variants and M16–M18's recovery tools.
  - **Accept** the [product matrix](verification.md#product-matrix) from fresh inputs. Regenerate twice after edits. Reject missing assets, stale provenance, accidental broker imports and migration code in serving commands. Check no shop, simulator, fixture identity or source-checkout dependency. Prove ordinary builds and package tests require no stores.

- [x] **M23 · Exercise independent images with owner-scoped provisioning.** Update `dev/internal/probe`, build inputs, smoke cases and `dev/evidence.py` together. Provision and migrate once per owner, mount separate credentials, retain exact image and migration digests, and observe actual durable outcomes. Keep ticker probes intact.
  - **Requires** M22's command inventory and generated product, and M03's owner schema package.
  - **Accept** observe API and relay sharing one Orders database, separate Audit and recovery commands, and a working autonomous Solo. Swapped roles, wrong images, missing smoke evidence and tick-only proof for durable work fail. Test the actual non-root image, read-only filesystem, private network and termination.

## PR 13 · Add Messaging after user edits

- [x] **M24 · Install a capability without overwriting an adopted product.** Implement the [preview and patch path](product.md#add-a-component-to-an-edited-product) using the prior starter inputs, selected trusted successor, provenance and isolated staging. Include service wiring, worker, grants, additive migrations, probes, upgrade instructions and a return path.
  - **Requires** M22's selected assets and worker generation and M23's executable product checks.
  - **Accept** preserve modified logic, dependencies, recipes, config, tests and applied SQL. Repeat installation with an empty diff. Conflict, stale inputs and unsafe paths leave the original untouched. Rehearse interrupted application and return using retained inputs. Prove removal waits for outstanding obligations and keeps migration history.
  - **Decision** identify a verified checkout or signed payload for missing assets. A hash alone cannot reconstruct an edited file's baseline.

## PR 14 · Compatibility, restore and release

- [x] **M25 · Make CI enforce the required Messaging cases.** Wire named inventories into `dev/verify.py`, `dev/ci.sh`, contracts, image evidence and the existing verification owner. Keep unit tests Docker-free. Fail required runs on missing dependencies, cases, skipped probes and mismatched revisions.
  - **Requires** M19–M21's failure cases, M23's smoke evidence and M24's edited-product scenarios.
  - **Accept** route event-only, fixture SQL-only, mixed executable, removal and distribution changes through the [required checks](verification.md#b-repository-ci). Demonstrate failure on an omitted case and success on intact evidence. Preserve the Stage 3 suite. Distinguish PR verification, main integrity, main health and full release evidence.

- [x] **M26 · Qualify mixed versions and the rollback cutoff.** Exercise N−1/N readers and writers, old job kinds, saved replies, original routes, pending revisions and quarantined bytes through schema expansion and leader turnover. Gate new writers until subscribers, recovery readers, leaders and executors understand the new history.
  - **Requires** M06's eligible leaders, M08 and M10's historical fixtures, M17's redrive and M23's independent commands.
  - **Accept** prove both compatible directions and an actual rollback within the supported window. Block old leaders from unknown work and reject rollback after incompatible writes. Demonstrate forward repair without automatic Down. Label any synthetic predecessor explicitly.

- [x] **M27 · Rehearse replicated delivery and staggered restore.** Exercise replicated JetStream, leader and node loss, lost advisories and [isolated recovery](recovery.md#restore-independently-backed-up-stores). Fence stale writers, redrive and external sends. Restore each owner's complete unit and compare surviving identities through owner exports.
  - **Requires** M19's reproducible histories and M16–M18's reconciliation, redrive and disposition procedures.
  - **Accept** recover producer-behind, stream-behind, consumer-behind and cursor-behind cases. Include an expired original, reused sequence and uncertain simulated provider outcome. Prove the provider reference prevents a second action or premature release. Reopen only on proven outcomes or documented owner disposition. Report remaining loss and time.

- [x] **M28 · Produce a verifiable offline candidate and release decision.** Bind each tested command digest to its source, migration package, job and wire readers, routing, role and recovery requirements. Check SBOM, provenance, scans, signatures, notices and retrieval of corresponding MPL-covered source for every affected executable.
  - **Requires** M25's complete CI inventory, M26's compatibility bounds and M27's recovery evidence.
  - **Accept** verify the same candidate offline. Tampered SQL, digest, manifest, missing notices, missing source access or skipped evidence blocks handoff. Record pass, failure or remaining owner evidence for each of the [six ADR 005 gates](verification.md#six-adr-005-release-gates) and the [whole repository matrix](verification.md#preserve-the-whole-minimum-matrix). Update roadmap claims only to the demonstrated level.

## Deployment owner · Separate from local completion

See the [deployment handoff](qualification.md#deployment-handoff) and [owner evidence record](../../../tests/messaging-release.md#deployment-owner-record). Local completion leaves this gate open.

- [ ] **M29 · Qualify a specific deployment before making production claims.** Use an authorized environment and the intended failure domains, real predecessor, trust roots, registry, provider and operator procedures. Keep this evidence separate from disposable runs and hosted CI.
  - **Requires** M28's exact candidate and open evidence list, plus owner-approved workload, retention, privacy, access, latency, outage, RPO and RTO requirements.
  - **Accept** verify actual predecessor rollback, credential rotation and alert delivery. Measure replicated sync policies, failover, useful catch-up under surge, restore and provider reconciliation at representative volumes. Record measured bounds, residual risks, MPL distribution review and approval status. Leave unmet gates open.
  - **Decision** revisit archival, strict sequencing or stronger admission only if the [measured limits or owner contract](implementation.md#open-decisions-and-triggers) exceed this design. Full shop choreography remains with [Stage 5](review.md#stage-5-handoff).
