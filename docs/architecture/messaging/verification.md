# Verification and independent release

[Stage 4 guide](README.md) · [Failure matrix](failures.md) · [Implementation plan](implementation.md) · [Repository verification owner](../../../tests/README.md)

Keep three evidence levels. [Local observations](qualification.md) apply only to the tested revision and conditions. CI records the repository cases it actually ran. The deployment owner qualifies the chosen artifacts against the intended infrastructure. **[Promotion remains on hold](../../../tests/messaging-release.md).**

## A. Disposable processes to settle design risks

Run real PostgreSQL and JetStream instances with isolated data and credentials. Exercise River through the same workers and transactions as the example services.

| Experiment | Falsifiable assumption |
| --- | --- |
| Goose and River in one migration run, lose the DDL session, interrupt after bootstrap, between 004 and 006 and after a River commit before verification | Same-session locking and recoverable per-version history hold on a fresh and a populated Stage 3 database. Reject wrong line, hash, missing step and downgrade |
| Application InsertTx and maintenance under real separate logins | Qualify UPDATE(kind) with a negative control, check payload and state denials, omit removed routines. Prove worker-only success and refusal of missing declared roles |
| Two leader candidates with retained old kinds, cancelled and discarded jobs | Every eligible leader preserves old work through rescue and cleanup |
| Kill a final relay claimant before Work and after PubAck | Despite identical job status, the operator can investigate broker acceptance before allowing another attempt |
| Kill a real consumer on both sides of COMMIT and withhold the commit reply | Inbox, effect and obligatory follow-up cannot diverge |
| Delay sequence 1, exhaust sequence 2 and lose its advisory while the handler is down | Independent reconciliation captures 2 before expiry despite a stationary AckFloor. Repeat with a slow successful commit and no second effect |
| Change bytes or metadata under one ID inside and outside deduplication | Producer protects suppressed conflicts and Inbox catches delivered conflicts |
| Orders expiry with no NATS | Draft expiry survives restart, an obsolete claim loses to extension or cancellation and the current deadline remains covered. Bound any use of snooze |
| Long broker outage and recovery under new arrivals | Admission preserves headroom and useful replay, backlog can drain |

## B. Repository CI

Use the [named Messaging inventory](../../../dev/policy/messaging-tests.txt), [local commands](../../../tests/messaging.md) and [CI selection policy](../../../.github/workflows/README.md). Ordinary package tests run without Docker. A required integration run needs its dependencies, positive controls and every selected result. Check that changes to fixture SQL, event contracts or shared runtime code still select the relevant cases. Record the tested tree, environment, interventions and sanitized outcomes.

| Owner | Decisive observation |
| --- | --- |
| [Platform](../../../internal/platform/) and [service packages](../../../tests/adoption/testdata/messaging/services/) | Deadlines, cancellation, transitions, error classes and registration. Check mounted Orders authorization, conflicting keys, missing vs zero, headers and historical replay |
| [Database](../../../tests/messaging/database/) | Real role grants, migration order, lock loss, resume and recovery constraints |
| [Worker recovery](../../../tests/adoption/worker_recovery_test.go) | Local expiry without a broker, leader turnover with both kinds present and recovery of the original publication |
| [Transport](../../../tests/integration/jetstream/) | Effective stream and pull settings, identity restrictions, storage rejection, reconnect and drain |
| [Process rehearsals](../../../tests/e2e/README.md) | Rollback and commit reply loss, readiness, independent restart, redelivery, pressure, forced exit and drain |
| [Image smoke](../../../tests/integration/messaging_images_test.go) | Actual API, relay, Catalog, Audit and reconciliation images, separate owner databases and durable effects |
| [Reconciliation](../../../tests/resilience/reconcile_test.go) | Lost final advisory, independent capture, uncertain history, late evidence and approved redrive |
| [Retained history](../../../tests/compatibility/messaging/README.md) | Current readers of stored jobs, saved replies, pending revisions and quarantined bytes |

### Persisted compatibility fixtures

The [event fixtures](../../../tests/compatibility/events/) keep original payloads and multivalue headers. The [job fixtures](../../../tests/compatibility/jobs/) preserve publication and expiry arguments. Pin version, decoded meaning, ID, destination, subject, immutable attributes and payload bytes. Compare a legacy nanosecond timestamp with canonical microseconds. Change only the timestamp spelling to challenge identity. Exercise job decoding after a destination default changes.

Keep historical fixtures independent of the current writer. Run `TestRetainedMessagingHistory` for the stored Orders reply, publication and expiry work and the populated Projection migration. Run `TestWorkerRecovery` for actual River leadership. An adopting product must check its own predecessor and all versions that can overlap or read restored work.

### Recovery and shutdown acceptance

Use the [failure matrix](failures.md) for owner-specific teardown and recovery checks. Include these counterexamples in named cases.

* **Coverage.** Start after earlier history, expire the earliest unverified record during lookup, repeat the pass and recreate the stream with a reused sequence. Check generation isolation, inclusive unresolved ranges, alerting and explicit disposition. A filtered hole alone cannot prove message loss.
* **Redrive.** Race two operators. Kill the winner after attempt admission, after a known rollback before recording failure, and after effect commit before its reply. Inspect attempt history, terminal case, local effect and mandatory follow-up. Verify stale writes cannot reopen a resolved case, conflicts cannot auto-replay and both success and refusal retain evidence.
* **Shutdown.** Signal during admission and with buffered deliveries including a last attempt. Verify no late business admission, successful joins before pool closure, evidence of completed connection drain or a bounded forced exit, and recovery of all unacknowledged work.
* **Pressure.** Lose the capacity probe, grow WAL separately, then drain the queue without shrinking the allocated table. Observe close and reopen decisions, useful replay, measured spare throughput and successful fresh admissions after repair.

### Decisive end-to-end rehearsal

Build the [Orders, Catalog and Audit fixture](../../../tests/adoption/testdata/messaging/services/) directly from source alongside [Standalone](../../../services/standalone/). Provision two databases with separate logins and a file-backed stream with known settings. Run independent processes and use independent verification connections. Synchronize at exact boundaries, including withholding a real COMMIT response. Sleeping and guessing when to kill a process does not place the failure. Keep all test controls outside released binaries.

| Step | Intervention | Evidence to inspect |
| --- | --- | --- |
| 1 | Stop JetStream | Orders API can still accept work |
| 2 | Race equal K on two replicas | One draft, one saved decision, one publication job. If expiry is selected, check that separate scheduled kind independently |
| 3 | Change input under K | 422 `idempotency_payload_mismatch` with the original decision intact. Distinguish both 409 cases in separate mounted tests |
| 4 | Stop Catalog and replay K | Same snapshot and no additional peer calls |
| 5 | Submit K2 | Bounded refusal for new work |
| 6 | Restore JetStream | Saved E reaches the expected stream with original bytes |
| 7 | Kill relay after PubAck and before completion | Persisted stream entry and unfinished River job |
| 8 | Replace the relay and retry the stored job. Revoke authorization in a separate run | Original destination, E and bytes on retry, confirmed completion. A revoked route must hold the job |
| 9 | Kill Audit after COMMIT before ACK | One receipt and one committed audit effect already visible |
| 10 | Restart Audit | Actual repeated delivery reaches the same logical subscriber |
| 11 | Republish outside the duplicate window | Distinct stream sequences, one effect and one required continuation if selected |
| 12 | Start a second independent subscriber at the agreed boundary | Its own single effect |
| 13 | Stop stores and exercise Standalone | Independent successful operation |

Set each barrier before allowing the target to cross it. In particular arm the relay barrier before broker restoration and hold Audit pulls until ready to observe the consumer fault. An Audit commit could otherwise precede relay completion. Repeat with death before COMMIT, confirmed rollback, failed enqueue and lost replies. Count actual mutations, continuations and deliveries as well as final rows. A uniqueness constraint on the displayed audit row alone could conceal repeated work.

For HTTP, exercise a quoted key, repeated and invalid keys, current authorization after revocation, unbound stale-price refusal and historical values after an edit. Verify a lost commit reply returns the existing 500 `outcome_unknown` when possible. Check a proven pre-commit timeout independently. Keep Notes' 409 mapping unchanged. An isolated fixture can inject a trusted test principal at a controlled boundary. Never ship a client-controlled principal header in the product.

### Command independence

Inspect each process's [linked imports](product.md#check-the-command-boundary), configuration, credentials and observed behavior. Keep the [Data checks](../../../tests/data.md) separate so a plain database or cache user can operate without Messaging.

| Process | Acceptance |
| --- | --- |
| Standalone | Serves requests with PostgreSQL and JetStream down |
| Orders API | Saves the draft, replay result, publication and expiry together while the broker is down. Requires no relay or migration code |
| Orders jobs | Runs expiry through restart without NATS. An obsolete claim cannot expire an extended draft |
| Orders relay | Fetches only publication work. Rechecks the original binding and authorized destination before sending |
| Audit and reconciliation | Worker and migrator only, no undeclared application login or River. Reconcile while the main handler is stopped |
| Projection | Receipt, effect and required follow-up commit together |

Migrate once per owner, verify separate runtime credentials and challenge swapped logins. A timer tick cannot prove completion of durable work. Keep role, readiness and image checks attached to the process they exercise.

### Preserve the whole minimum matrix

The [repository test plan](../../../tests/README.md) also covers request parsing and authorization, cache and Collector outage, overload isolation, secret markers, trace propagation, alert delivery and drain. Keep named evidence or explicit open obligations for each applicable promise. A product with external effects must test provider acceptance followed by a lost reply. A local database result alone cannot authorize a second charge.

## C. Deployment owner

Require actual target topology and failure domains, disk and sync behavior, managed-service limits, PostgreSQL replication and failover, workload identities and credential rotation. Measure realistic message sizes, sustained throughput, surge, contention, spare storage, alert arrival and resolution. Rehearse isolated restore on real data volumes with outstanding work, missed deliveries and independently timed backups. Prove provider reconciliation and rollback to the actual preceding service digest. Record measured loss and recovery times against agreed RPO/RTO. A synthetic predecessor, single local NATS process or emulated image cannot settle these claims. Compare a strict JetStream sync policy against the approved alternative under representative writes. Exercise PostgreSQL failover after publication, check for orphaned events, and measure authorized repair from retained source data. Document the failure domains and observed bounds before making a zero-loss claim.

## Six ADR 005 release gates

| [ADR 005](../../decisions/005-delivery-profile.md) condition | Required evidence |
| --- | --- |
| 1. Preserve unresolved obligations | Discarded and cancelled jobs survive cleanup. Completed payloads cover broker repair. Exercise disk pressure, admission control and explicit disposition |
| 2. Qualify all maintenance leaders | Turnover with old and new work, common retention, compatible rescue and exclusion of partial registries |
| 3. Separate roles | Actual InsertTx under limited app grants, worker fetch, scheduling, completion, rescue and maintenance, sole migrator DDL authority and negative grants checks after upgrade |
| 4. Replication and durable quarantine | Lose a node, leader, acknowledgement and advisory. Retrieve the original, restart and repair under a replicated profile. Deployment owner qualifies real failure domains |
| 5. River licensing | Match covered source, changes, notices and recipient access to every distributed executable |
| 6. Full failure matrix | Evidence for independent processes, compatibility, restore, observability and all remaining obligations of the repository plan |

### Distribution and MPL

River OSS and the selected riverpgxv5 are covered by MPL 2.0. Preserve the starter's MIT license and all applicable third-party notices. When distributing executables, make the corresponding covered source including modifications available and tell recipients how to obtain it. Review [River LICENSE](https://github.com/riverqueue/river/blob/v0.51.2/LICENSE), [driver LICENSE](https://github.com/riverqueue/river/blob/v0.51.2/riverdriver/riverpgxv5/LICENSE), [MPL sections 3.1–3.3](https://www.mozilla.org/en-US/MPL/2.0/) and [Mozilla's FAQ](https://www.mozilla.org/en-US/MPL/2.0/FAQ/).

Inventory the enqueue API, worker, migrator, transitive dependencies and images independently. Bind notices and a matching source bundle or other verified source retrieval route to each release. Exercise retrieval as a recipient. Review modified upstream files and separately operated or bundled servers. A notice alone cannot establish source availability.

## Bind the release and rollback window

Follow the [backend handoff](../../operations/release.md) and [ADR 007](../../decisions/007-release.md). For each affected server identify the tested image, listener and health contract, configuration, trust inputs, grants, dashboards, alerts and recovery procedures. For database owners include the [migration inputs and verification](postgres.md). Serialize a schema change once per owner while checking every affected command.

| Owner | Preserve and verify |
| --- | --- |
| Service | Supported event types, subjects, job kinds, argument versions, storage range, destination bindings and retained reader results |
| Worker | Queues, leader eligibility and compatible retention, retry and rescue settings |
| Infrastructure | Stream and durable configuration, subscription start and filter, source generation, reply prefixes and qualified permissions |
| Operator | Supported histories, authorized actions, restore order, provider reconciliation and reopening rules |
| Distributor | Artifact identity, per-executable notices, covered components and source access |

The deployment owner verifies artifact identity, approvals and the actual rollout window. Introduce compatible readers before writers, including every leader and recovery command. Revert to the prior image and config only while it understands all retained work. After incompatible writes stop affected writers and repair forward. Preserve applied SQL history and keep older event, receipt and job readers while recovery can still use them.
