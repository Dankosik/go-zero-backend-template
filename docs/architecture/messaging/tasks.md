# Stage 4 — Messaging acceptance checklist

[Architecture](README.md) · [Dependencies and rollback](implementation.md) · [Decision record](review.md) · [Failure matrix](failures.md) · [Acceptance and release](verification.md)

Use these criteria when changing a capability. Task IDs connect the [acceptance boundaries](ownership.md) to the [local qualification record](qualification.md). Results apply to the revisions and environments named there. See the [current checks](../../../tests/messaging.md) and [release decision](../../../tests/messaging-release.md) before relying on a guarantee.

Start with M01, then use M02–M05 for the first brokerless result. M07 and M09 can proceed independently after M01. Follow the [source integration guide](product.md) and use the owning service's Go code, contract inputs and SQL.

Record the tested revision, environment, intervention, positive control and observed result. Inspect durable state through a fresh connection and the next caller's response. Keep ordinary Go tests independent of Docker. Use isolated real processes for transaction, broker and failure claims. Keep test barriers, shop services and synthetic principals confined to the fixture. Follow the [decision record](review.md#rejected-approaches) when evaluating alternatives.

## Contracts and verification

- **M01 · Give every promise an owner and a counterexample.** See the [acceptance boundaries](ownership.md) and [review evidence](qualification.md). Reconcile the [decision owners](implementation.md#decision-owners) with the current ADRs, [HTTP outcomes](draft.md#http-outcomes-for-orders), [wire profile](contracts.md), [recovery](recovery.md) and [repository tests](../../../tests/README.md). Preserve ADR 005 over 002 and keep roadmap status evidence-based.
  - **Requires** the current owner documents and implementation only.
  - **Accept** when each transition from client key to ACK identifies what committed, what can repeat, who repairs it and which disposable, CI or owner check can disprove the promise. Distinguish proposals from approved decisions. Record unresolved measurements against the tasks below.

## Database roles

- **M02 · Run a worker under its own verified login.** Check [provisioning](../../../deploy/postgres.sql), [role constructors](../../../internal/platform/postgres/pool.go), [migration admission](../../../dev/migrate/history.go) and probes against each owner's declared runtime roles. Preserve TLS, target, ownership and journal protections.
  - **Requires** M01's [owner and role contract](postgres.md#validate-the-selected-roles).
  - **Accept** Orders with separate app, worker and migrator credentials and Audit with worker and migrator only. Deny a missing required role, swapped login, inherited privilege, runtime DDL, journal and cross-owner access. Keep the [Data examples](../../../tests/data.md) independent of River.

## River schema and permissions

- **M03 · Apply and resume River migrations under the executing session's lock.** Integrate pinned River OSS and matching riverpgxv5 with `dev/migrate` and `dev/migrations.py`. Bind the release to ordered hashes, line, module, target and role set. Admit initial history and file list together, then apply River before dependent Goose SQL. Preserve per-version commits, existing history and `verify.sql`.
  - **Requires** M02's verified migrator and declared login set.
  - **Accept** a clean database, populated Stage 3 upgrade and repeat. Observe backend PID and lock ownership. Interrupt bootstrap, versions 004–006 and the interval after the River commit. Prove a second migrator cannot overlap protected DDL and a lost session cannot continue. Resume only the approved prefix. Reject drift and downgrade.
  - **Decision** use the [shared session](postgres.md#first-integration-experiment) for native River migrations and Goose. Never apply the same SQL through both tools or automate Down.

- **M04 · Prove the least privileges for enqueue and maintenance.** Write owner migrations and postconditions against the actual final River objects. Exercise the normal InsertTx path and worker claim, completion, scheduling, leadership, rescue and cleanup under the selected roles.
  - **Requires** M03's pinned final schema and repeatable upgrade.
  - **Accept** successful enqueue without API DELETE or DDL, with controls for sequence, function, SELECT and column UPDATE privileges. Verify payload and state rewrites fail under the API role. Omit the removed `river_job_notify()` function. Demonstrate maintenance without implicit administrative grants after upgrade.
  - **Decision** if the required `UPDATE(kind)` authority exceeds the owner's trust policy, resolve that constraint before exposing enqueue. Qualify the [restricted reindex policy](postgres.md#candidate-enqueue-permissions).

## Brokerless jobs

- **M05 · Expire a draft once after downtime.** Use `internal/platform/jobs` and a disposable service with go-zero ServiceContext. Save the draft, deadline and scheduled `DraftExpiryCheck` on one pgx.Tx. Check authoritative time, state and revision and complete the job with the local effect using JobCompleteTx. Keep NATS absent.
  - **Requires** M04's working enqueue and worker roles.
  - **Accept** rollback leaves neither obligation nor mutation. Stop all processes, restart after the deadline and observe one transition. Pause an old claim across extension and cancellation. The obsolete claim cannot expire the draft, and the replacement covers the new deadline. Check early execution, lost completion reply and termination during work. Preserve the [placement deadline rule](jobs.md#draft-expiry) for Stage 5.

- **M06 · Keep scheduled and exhausted work recoverable through leader turnover.** [Register all retained kinds](jobs.md#add-a-job-kind) on eligible leaders, exclude partial registries, set finite timeouts and longer rescue thresholds, and disable automatic removal of discarded and cancelled jobs.
  - **Requires** M05's working worker process and scheduled job.
  - **Accept** turnover resumes old scheduled and stuck jobs. Kill a claimant on its final attempt before Work and verify the retained record independently of the effect. Run cleanup and confirm unresolved jobs survive. If a kind uses snooze, demonstrate bounded age and count across restarts. See [River failure cases](jobs.md#three-failures-to-reproduce).

## Event contracts

- **M07 · Generate event bindings without disturbing RPC or user files.** Use Buf and the pinned Protobuf tools on the [Orders event](../../../tests/adoption/testdata/messaging/api/events/orders/events/v1/order_drafted.proto) and [Catalog RPC](../../../tests/adoption/testdata/messaging/api/proto/catalog/v1/catalog.proto). Keep service code editable.
  - **Requires** M01's producer ownership and [schema conventions](contracts.md#first-wire-fixture).
  - **Accept** two clean generations agree. Restoring a missing event binding preserves RPC output, handlers and migrations. An event-only diff is detected on the actual base and tested trees. Incompatible changes and silent removal of supported contracts fail.

- **M08 · Preserve event identity and exact wire evidence.** Implement the binary CloudEvents mapping and historical fixtures under `tests/compatibility/events/`. Emit UTC microseconds, retain raw time, and validate subject, source, type, schema, entity, revision and identical UUIDv7 values in `ce-id` and `Nats-Msg-Id`. Keep trace context out of equality.
  - **Requires** M07's typed payload and binding generation.
  - **Accept** original Protobuf bytes and multivalue headers round-trip. Equal legacy nanosecond deliveries match. A changed timestamp spelling conflicts even when SQL time agrees. Challenge ambiguous casing, repeated headers, escaping, missing versus zero, malformed data and unsupported versions against [retained examples](verification.md#persisted-compatibility-fixtures).

## JetStream resources and client

- **M09 · Exchange confirmed messages with scoped identities.** Use the [isolated TLS setup](../../../deploy/nats/) and [JetStream client](../../../internal/platform/jetstream/). Configure file-backed Limits, DiscardNew, bounded history, durable explicit-ACK pull, distinct reply prefixes, advisory capture and restricted recovery reads.
  - **Requires** M01's [transport and access contract](delivery.md#deployment-owned-stream-and-access). Transport fixtures suffice before Orders exists.
  - **Accept** PubAck, named pull, DoubleAck, reconnect, authorized lookup and independent subscriber progress. Deny the wrong stream, reply prefix, unauthorized subjects and runtime provisioning. Reject inconsistent effective BackOff, MaxDeliver and buffering settings. Fill the stream and demonstrate rejection while earlier messages remain readable before expiry.

## Transactional producer

- **M10 · Save the winning business decision and immutable publication on one transaction.** Implement `internal/platform/outbox` separately from the relay. Extend the disposable draft adapter with scoped request uniqueness, a versioned historical result and a saved destination, subject, immutable attributes, event ID, base64 bytes and digest. Pass the winning pgx.Tx to every write. Pin publication and expiry arguments under `tests/compatibility/jobs/`.
  - **Requires** M05's draft and local transaction, M08's validated wire format. Qualify the new kind against M06's leader rules before enabling writers.
  - **Accept** equal and conflicting overlapping inserts produce one draft, one receipt and one publication obligation. Count optional expiry separately. A loser reads the winner in a subsequent Read Committed statement. Encoding, domain or enqueue failure leaves no partial result. A lost commit reply reconciles through the original key on the primary. API imports no NATS or worker implementation.

- **M11 · Serve safe replay through mounted Orders when Catalog is offline.** Use the [Orders contract](draft.md#http-outcomes-for-orders) in the strict REST handler and service logic. Check authorization and the saved intent before a new-work quota or peer call. Check authoritative price outside the write transaction with a persistence reserve. Keep the route available for authorized replay.
  - **Requires** M10's atomic receipt and winner selection.
  - **Accept** race two replicas. A saved 201 preserves business values after edits or expiry and makes zero extra peer calls. New work fails within budget during outage. Exercise malformed and repeated keys, revoked access, 422 mismatch, distinct 409 codes, unbound stale-price refusal, 500 `outcome_unknown` and a proven pre-commit timeout. Preserve Notes behavior.

## Publication relay

- **M12 · Publish an outstanding obligation after broker recovery.** Run `orders/orders-worker` on a bounded publication queue in `internal/platform/outbox/relay`. Validate the saved destination and immutable binding. Publish outside SQL with bounded synchronous attempts owned by River. Complete only on valid confirmation from the expected stream with positive sequence.
  - **Requires** M06's retry and leader policy, M09's broker and ACLs, M10's retained job.
  - **Accept** withhold PubAck, then kill the relay after PubAck before completion. Observe rescue and identical bytes and ID inside and beyond the duplicate window. Changing defaults cannot redirect old work. Revoked destination authority holds it. Demonstrate bounded drain and restart with the original obligation.

## Transactional subscriber

- **M13 · Commit Audit once per logical subscriber.** Add the independent Audit migration and pull worker. Insert the unique `(logical_consumer, event_id)` receipt with the audit mutation in one pgx.Tx. On conflict read in a new statement, compare all immutable fields and original digest, and withhold acknowledgement on uncertain outcome. Keep plain Audit independent of River.
  - **Requires** M02's worker-only database, M08's wire examples and M09's durable subscription. A controlled publisher can supply the events.
  - **Accept** concurrent duplicates, multiple stream sequences, process death before COMMIT, lost COMMIT reply, death after COMMIT before ACK and lost ACK all converge to one local mutation. A second logical subscription applies its own effect. Verify actual redelivery and post-commit acknowledgement. Leave invalid deliveries recoverable until M14.

- **M14 · Transfer failed deliveries into durable quarantine.** Classify permanent, transient, incompatible and conflicting deliveries. Preserve original bytes, all exposed header values, safe reasons and a nullable event ID. Deduplicate physical evidence by logical subscriber, stream generation and sequence. Commit the copy before Term. Use delayed NAK for known transient failures.
  - **Requires** M13's committed identity comparison and subscriber transaction.
  - **Accept** conflicting bodies or attributes preserve the winning decision. Malformed deliveries survive without a usable ID. A failed or uncertain copy commit prevents terminal acknowledgement. A repeated capture is safe and a recreated stream can reuse a sequence. Check a fresh valid event still progresses.

## Follow-up, exhaustion and recovery

- **M15 · Deliver a mandatory continuation and repair a revision gap.** Use a separate stateful fixture selecting Inbox and Outbox. Commit the receipt, allowed transition and follow-up InsertTx together. Save an out-of-order event durably before ACK, separately from applied receipts. Keep Audit append-only.
  - **Requires** M13's transactional handler, M10's enqueue and M12's relay to observe the emitted result.
  - **Accept** a failed follow-up rolls back the effect and receipt. After restart the missing predecessor unblocks its successor exactly once while other entities progress. Reject contradictory transitions and prove duplicate delivery creates no second continuation. Follow [revision semantics](contracts.md#out-of-order-delivery).

- **M16 · Locate missing work with the consumer stopped.** Add an independently runnable `audit/audit-reconcile`. Inspect advisories and scan the retained subscription range to a fixed LastSeq outside SQL transactions. Persist subscription start, generation, filter, coverage and unresolved ranges. Recheck FirstSeq and generation before completing each pass.
  - **Requires** M09's history access, M13's receipts and M14's durable capture.
  - **Accept** delay sequence 1, exhaust sequence 2 and lose its advisory. Capture 2 before expiry with AckFloor stalled. Exercise a late commit, a duplicate under a new sequence, filtered subjects, expiry during lookup, a new generation and repeated passes. Observe [unverified ranges](recovery.md#unverified-history) and alerts without inventing lost effects.

- **M17 · Redrive one subscriber's case safely after interruption.** Add restricted inspection, authorization, attempt history and explicit disposition. Persist an attempt ID and consumed budget before dispatch. Close the case in the same transaction as the matching local outcome and required continuation. Record known rollback separately and reconcile unknown commits. Never automatically replay malformed or conflicting evidence.
  - **Requires** M14's cases and M15's verifiable follow-up path. Use the same [Inbox and recovery contract](recovery.md#controlled-redrive).
  - **Accept** race two operators, kill after admission, after rollback before failure recording, and after commit before reply. Each start consumes its budget once. A stale completion cannot reopen a resolved case. A canary redrive keeps the original ID and bytes, touches only the selected subscriber and creates no second effect. A discard retains actor, reason and dependent outcomes.

- **M18 · Repair exhausted producer jobs without inventing another event.** Add authorized investigation and an auditable retry or disposition for retained discarded and cancelled jobs. Verify the business decision first. Use JobRetryTx for eligible retries with the decision record. Prevent routine cancellation of required publications.
  - **Requires** M06's retained exhausted jobs and M12's confirmation path.
  - **Accept** distinguish death before Work from death after acceptance with the same exhausted state. Deny unauthorized and ineligible retries. Interruption cannot leave an unaudited retry. Retry the original binding and show retained evidence for explicitly closed cases.

## Process and failure qualification

- **M19 · Prove draft delivery through a broker outage.** Run the [13-step rehearsal](verification.md#decisive-end-to-end-rehearsal) using independent processes, two owner databases, test-only barriers and fresh verification connections.
  - **Requires** M11's mounted API, M12's relay, M13's Audit, M15's continuation and M16–M18's recovery paths.
  - **Accept** observe the original request, receipt, obligation, confirmed stream entry, unfinished relay, actual repeated delivery, single audit effect and independent second subscriber. Include both sides of COMMIT and PubAck, lost replies and duplicates outside the window. Prove Standalone still serves with all stores stopped.

- **M20 · Keep replay usable under pressure and reopen safely.** Implement [bounded demand and capacity signals](operations.md#decide-when-to-reopen) per owner. Include actual disk and WAL, sample freshness, dedicated connections, old and new replicas, scheduled work, recovery margin and oldest unresolved age. Close new admissions before mutation, use hysteresis and pace catch-up.
  - **Requires** M11's separate replay path, M12's real publication backlog and M16's coverage and age signals.
  - **Accept** fill the stream, lose a probe, grow WAL independently and drain without shrinking allocated pages. Measure useful replay and neighbor replies, rejected new work, distinct completions and decreasing oldest age. Verify gradual reopening and a successful new commit.
  - **Decision** derive thresholds and scan frequency from measured workload and outage targets. Revisit indexing or incremental scanning only if measured cost threatens the supported window.

- **M21 · Stop workers without losing buffered work or leaking data.** Coordinate admission and in-flight registration, stop acquisition, join admitted work and observe NATS connection closure before releasing dependencies. Carry safe correlation from the first request and link subsequent attempts. Expose bounded job, subscriber, recovery and pressure signals.
  - **Requires** M05's local executor, M12's relay, M13's callbacks and M16's independent last-attempt recovery.
  - **Accept** exercise startup failure, early SIGTERM, a full buffer including the final delivery, timeout escalation, SIGKILL and rolling overlap. No late business admission or access to closed dependencies. Show successful drain or recoverable forced exit. Inspect logs, errors, traces and evidence for secret markers including 404, overload and exporter failures. Verify signals remain optional for commits.

## Command and image boundaries

- **M22 · Keep dependencies local to each command.** Check [process imports](product.md#check-the-command-boundary) and the [command matrix](verification.md#command-independence) against the services in source.
  - **Requires** M05–06's local jobs, M11's API, M12's relay, M13–15's subscriber variants and M16–18's repair paths.
  - **Accept** no relay, broker or migration logic in the API. Start local expiry without NATS. Register all retained kinds on both eligible leaders and restrict each to its own queue. Reject an unknown kind and an incomplete relay. Keep Audit independent of River.

- **M23 · Exercise independent images with owner-scoped provisioning.** Provision and migrate once per owner, mount separate credentials and observe actual durable outcomes in [TestMessagingSmokeImages](../../../tests/integration/messaging_images_test.go).
  - **Requires** M22's command inventory and M03's owner schema package.
  - **Accept** observe the API and relay sharing one Orders database and separate Audit and reconciliation commands. Challenge the expected role, image and durable evidence. A successful process start or timer tick alone cannot establish delivery.

M24 is retired. The [service owner](../../decisions/003-distribution.md) applies changes in source and preserves applied SQL and outstanding obligations.

## Repository, recovery and handoff

- **M25 · Enforce the required Messaging cases.** Follow the [CI selection policy](verification.md#b-repository-ci) and [named inventory](../../../dev/policy/messaging-tests.txt).
  - **Requires** M19–21's failure cases and M23's image checks.
  - **Accept** route event, fixture SQL and mixed executable changes through the applicable checks. Fail a required run on omitted or skipped evidence. Prove success on the intact control. A successful PR or main check alone cannot authorize release.

- **M26 · Read outstanding obligations after a change.** Run `TestRetainedMessagingHistory` with [stored inputs](../../../tests/compatibility/messaging/README.md).
  - **Requires** M06's leaders, M08 and M10's historical fixtures and M17's redrive.
  - **Accept** serve an existing v1 reply, handle retained publication and expiry jobs, and recover a quarantined predecessor and parked successor after migrating a populated Projection. Check actual overlapping binaries separately in M29.

- **M27 · Recover a lost final delivery.** Run [TestReconcileLostFinalDelivery](../../../tests/resilience/reconcile_test.go) without a usable advisory. Apply the [recovery procedure](recovery.md).
  - **Requires** M16–18's independent capture, redrive and disposition procedures.
  - **Accept** capture the original while the handler is down, authorize a redrive and verify one effect. Keep missing history unresolved. An uncertain external action requires inquiry under its original reference. The deployment owner exercises replicated loss and independent restores.

- **M28 · Identify the backend inputs and open release evidence.** Follow the [backend handoff](../../operations/release.md) for each affected command.
  - **Requires** applicable M25–27 results, role and migration inputs, and the actual tested artifact identity.
  - **Accept** identify the settings, grants, supported readers, routing, signals, notices, source access and recovery instructions for that artifact. Reject mismatched inputs. Record missing evidence against the [six ADR 005 gates](verification.md#six-adr-005-release-gates). Promotion remains on hold.

## Deployment owner

- **M29 · Qualify a specific deployment before making production claims.** Use the [deployment record](../../../tests/messaging-release.md) for the intended failure domains, real predecessor, trust roots, registry, provider and operator procedures.
  - **Requires** M28's handoff plus owner-approved workload, retention, privacy, access, latency, outage, RPO and RTO requirements.
  - **Accept** exercise rollback across actual overlapping versions, credential rotation and alert delivery. Measure replicated sync policies, failover, useful catch-up under surge, independently timed restores and provider reconciliation at representative volumes. Record measured bounds, residual risks, MPL distribution review and approval status. Leave unmet gates open.
  - **Decision** revisit archival, strict sequencing or stronger admission only if the [measured limits or owner contract](implementation.md#open-decisions-and-triggers) exceed this design. Full shop choreography remains with [Stage 5](review.md#stage-5-handoff).
