# Verification and independent release

[Stage 4 guide](README.md) · [Failure matrix](failures.md) · [Implementation plan](implementation.md) · [Repository verification owner](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/tests/README.md)

Keep three evidence levels. A working local slice, a qualified template release and a production-ready deployment are different milestones. This page proposes evidence to collect. It does not report a passed Stage 4 gate.

## A. Disposable processes to settle design risks

Use real PostgreSQL, River and JetStream processes with isolated data and credentials. Promote the decisive experiments to reproducible named regressions after the mechanism is chosen.

| Experiment | Falsifiable assumption |
| --- | --- |
| Goose and River in one migration run, lose the DDL session, interrupt after bootstrap, between 004 and 006 and after a River commit before verification | Same-session locking and recoverable per-version history hold on a fresh and a populated Stage 3 database. Reject wrong line, hash, missing step and downgrade |
| Application InsertTx and maintenance under real separate logins | Qualify UPDATE(kind) with a negative control, check payload and state denials, omit removed routines. Prove worker-only success and refusal of missing declared roles |
| Two leader candidates with retained old kinds, cancelled and discarded jobs | Every eligible leader preserves old work through rescue and cleanup |
| Kill a final claimant before Work and after a confirmed external effect | The recovery path resolves both histories despite identical job status |
| Kill a real consumer on both sides of COMMIT and withhold the commit reply | Inbox, effect and obligatory follow-up cannot diverge |
| Delay sequence 1, exhaust sequence 2 and lose its advisory while the handler is down | Independent reconciliation captures 2 before expiry despite a stationary AckFloor. Repeat with a slow successful commit and no second effect |
| Change bytes or metadata under one ID inside and outside deduplication | Producer protects suppressed conflicts and Inbox catches delivered conflicts |
| Jobs-only product with no NATS | Draft expiry survives restart, an obsolete claim loses to extension or cancellation and the current deadline remains covered. Bound any use of snooze |
| Long broker outage and recovery under new arrivals | Admission preserves headroom and useful replay, backlog can drain |

## B. Repository CI

Follow [tests/README.md](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/tests/README.md), [Data qualification](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/tests/data.md) and [the CI selection policy](https://github.com/Dankosik/go-zero-backend-template/blob/acce010/.github/workflows/README.md). Extend repository-owned checks. Ordinary package tests keep running without Docker. Required integration runs fail on a missing dependency, skipped case, wrong probe or absent positive control. Keep the tested base, tree, run, attempt, platforms, versions and sanitized outcomes.

At [acce010](https://github.com/Dankosik/go-zero-backend-template/blob/acce010/docs/decisions/009-repository.md), `main-integrity` covers the pushed range and `main-health` runs a separate, coalesced build and ordinary tests. Neither proves the complete Messaging qualification. Exercise the planner with an adoption fixture SQL-only change, a mixed SQL and executable change and removal of a selection. The fixture-only path currently runs the Data inventory. Make it run the affected Messaging cases too or route those inputs to full verification. Keep the real current base and complete release evidence.

| Owner | Required observations |
| --- | --- |
| Package tests | Equality, deadlines, cancellation, transitions, error classes, bounded concurrency and leak checks |
| `tests/contract` | Mounted strict HTTP, authorization before protected body reads, conflicting keys, missing vs zero, headers, event semantics and retained bytes |
| `tests/integration` | Real stores, transaction rollback, uniqueness, roles, migrations, maintenance, retention and stream rejection |
| `tests/e2e` | Independent images of API, relay and Audit with separate owner databases |
| `tests/resilience` | SIGTERM, SIGKILL, reply loss, exhaustion, missing advisory, capture, redrive, overload and partial startup |
| `tests/compatibility` | Adjacent releases in both directions, retained events, jobs, receipts, pending work, quarantine, rollback and old decoders |
| `tests/adoption` | Fresh and edited products, failed installation without writes, repeat generation and autonomous Solo |

Start with a named inventory such as `dev/policy/messaging-tests.txt` and a separate integration profile following Stage 3. Route relevant shared runtime, migrations, generator, event contracts, probes, images and release changes to full verification. Preserve ordinary source, generated-file, race, secret, license and dependency checks. Inspect every actual command and verify the same candidate digest through smoke and handoff.

### Persisted compatibility fixtures

Keep independent historical examples under `tests/compatibility/events/` (binary payload plus multivalue headers) and `tests/compatibility/jobs/` (original publication and expiry arguments as stored in JSONB). Pin version, expected decoded meaning, ID, destination, subject, immutable attributes and payload bytes. Retain a legacy nanosecond timestamp, canonical microseconds, malformed duplicate names and an out-of-window duplicate. Change only the timestamp spelling to challenge identity. Exercise job decoding after a destination default changes.

Require active `events` and `jobs` evidence for selected or previously supported histories. Exercise old and new readers, real River leader registration and rejection of silent kind deletion. Regenerating fixtures from the current writer cannot establish compatibility. Plain products must retain their valid inapplicable cases.

### Recovery and shutdown acceptance

Use the [failure matrix](failures.md) for owner-specific teardown and recovery checks. Include these counterexamples in named cases.

* **Coverage.** Start after earlier history, expire the earliest unverified record during lookup, repeat the pass and recreate the stream with a reused sequence. Check generation isolation, inclusive unresolved ranges, alerting and explicit disposition. A filtered hole alone cannot prove message loss.
* **Redrive.** Race two operators. Kill the winner after attempt admission, after a known rollback before recording failure, and after effect commit before its reply. Inspect attempt history, terminal case, local effect and mandatory follow-up. Verify stale writes cannot reopen a resolved case, conflicts cannot auto-replay and both success and refusal retain evidence.
* **Shutdown.** Signal during admission and with buffered deliveries including a last attempt. Verify no late business admission, successful joins before pool closure, evidence of completed connection drain or a bounded forced exit, and recovery of all unacknowledged work.
* **Pressure.** Lose the capacity probe, grow WAL separately, then drain the queue without shrinking the allocated table. Observe close and reopen decisions, useful replay, measured spare throughput and successful fresh admissions after repair.

### Decisive end-to-end rehearsal

Create a clean product outside the source checkout. Add disposable Orders, Catalog and Audit fixtures. Provision two databases with separate logins and a file-backed stream with known settings. Run independent processes and use independent verification connections. Use test-only synchronization at exact boundaries, including the Data pattern of withholding a real COMMIT response. Sleeping and guessing when to kill a process does not place the failure. Keep all test controls outside released binaries.

| Step | Intervention | Evidence to inspect |
| --- | --- | --- |
| 1 | Stop JetStream | Orders API can still accept work |
| 2 | Race equal K on two replicas | One draft, one saved decision, one publication job. If expiry is selected, check that separate scheduled kind independently |
| 3 | Change input under K | 422 `idempotency_payload_mismatch` with the original decision intact. Distinguish both 409 cases in separate mounted tests |
| 4 | Stop Catalog and replay K | Same snapshot and no additional peer calls |
| 5 | Submit K2 | Bounded refusal for new work |
| 6 | Restore JetStream | Saved E reaches the expected stream with original bytes |
| 7 | Kill relay after PubAck and before completion | Persisted stream entry and unfinished River job |
| 8 | Replace relay with a changed routing default | Original destination, E and bytes on retry, confirmed completion. Removing authorization must hold the job |
| 9 | Kill Audit after COMMIT before ACK | One receipt and one committed audit effect already visible |
| 10 | Restart Audit | Actual repeated delivery reaches the same logical subscriber |
| 11 | Republish outside the duplicate window | Distinct stream sequences, one effect and one required continuation if selected |
| 12 | Start a second independent subscriber at the agreed boundary | Its own single effect |
| 13 | Stop stores and exercise Solo | Independent successful operation |

Set each barrier before allowing the target to cross it. In particular arm the relay barrier before broker restoration and hold Audit pulls until ready to observe the consumer fault. An Audit commit could otherwise precede relay completion. Repeat with death before COMMIT, confirmed rollback, failed enqueue and lost replies. Count actual mutations, continuations and deliveries as well as final rows. A uniqueness constraint on the displayed audit row alone could conceal repeated work.

For HTTP, exercise a quoted key, repeated and invalid keys, current authorization after revocation, unbound stale-price refusal and historical values after an edit. Verify a lost commit reply returns the existing 500 `outcome_unknown` when possible. Check a proven pre-commit timeout independently. Keep Notes' 409 mapping unchanged. An isolated fixture can inject a trusted test principal at a controlled boundary. Never ship a client-controlled principal header in the product.

### Product matrix

| Product | Acceptance |
| --- | --- |
| Minimal | No runtime PG or NATS requirement |
| PostgreSQL | Stage 3 still works without River |
| Cache | Cache-only path needs no PostgreSQL tooling |
| PostgreSQL plus cache | Existing Data behavior and mixed process isolation |
| Jobs | Restart before and after the expiry deadline without NATS. No early application, one final transition, no effect from superseded work |
| Outbox | Producer works offline, relay publishes separately |
| Inbox | Worker and migrator only, no undeclared application login or River. Reconcile while the main handler is stopped |
| Inbox plus Outbox | Receipt, effect and follow-up commit together |
| Mixed | API and worker share one provisioned and migrated owner database with separate credentials. Swapped logins fail. Prove ticker and durable smoke cases observe different behavior |
| Edited | Install, repeat, conflict without mutation and return patch preserve user work |

Inspect module path, source commit, selected assets, hashes, YAML and linked import graph. Regenerate twice after real edits. Reject a missing asset, mismatched declaration, leaked shop fixture, synthetic principal, credential or dependency on the template checkout. Verify each component brings migration, configuration, local setup, grants, failure checks, diagnostics and recovery. Check [command dependency boundaries](product.md#check-the-command-boundary) for every linked target including a worker added to an edited owner. Exercise the same add-worker twice, incompatible edits, missing assets and unchanged user recipes.

### Preserve the whole minimum matrix

The [repository matrix](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/tests/README.md#minimum-failure-matrix) also covers unauthorized malformed requests before body reads, duplicate JSON members, trailing documents, exact and oversized chunked bodies, stale owners after handoff, pagination through a deleted boundary where promised, provider success with a lost reply, cache and Collector outage, overload isolation, secret markers including 404 and RPC errors, trace propagation, alert delivery and drain. Keep named evidence or explicit open release obligations for each applicable promise. A narrow simulator can exercise the provider boundary. Full checkout and signal navigation still require their owning stages.

## C. Deployment owner

Require actual target topology and failure domains, disk and sync behavior, managed-service limits, PostgreSQL replication and failover, workload identities and credential rotation. Measure realistic message sizes, sustained throughput, surge, contention, spare storage, alert arrival and resolution. Rehearse isolated restore on real data volumes with outstanding work, missed deliveries and independently timed backups. Prove provider reconciliation and rollback to the actual preceding service digest. Record measured loss and recovery times against agreed RPO/RTO. A synthetic predecessor, single local NATS process or emulated image cannot settle these claims. Compare a strict JetStream sync policy against the approved alternative under representative writes. Exercise PostgreSQL failover after publication, check for orphaned events, and measure authorized repair from retained source data. Document the failure domains and observed bounds before making a zero-loss claim.

## Six ADR 005 release gates

| [ADR 005](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/decisions/005-delivery-profile.md) condition | Required evidence |
| --- | --- |
| 1. Preserve unresolved obligations | Discarded and cancelled jobs survive cleanup. Completed payloads cover broker repair. Exercise disk pressure, admission control and explicit disposition |
| 2. Qualify all maintenance leaders | Turnover with old and new work, common retention, compatible rescue and exclusion of partial registries |
| 3. Separate roles | Actual InsertTx under limited app grants, worker fetch, scheduling, completion, rescue and maintenance, sole migrator DDL authority and negative grants checks after upgrade |
| 4. Replication and durable quarantine | Lose a node, leader, acknowledgement and advisory. Retrieve the original, restart and repair under a replicated profile. Deployment owner qualifies real failure domains |
| 5. River licensing | Match covered source, changes, notices and recipient access to every distributed executable |
| 6. Full failure matrix | Evidence for independent processes, compatibility, restore, observability and all remaining obligations of the repository plan |

### Distribution and MPL

River OSS and the selected riverpgxv5 are covered by MPL 2.0. Preserve the starter's MIT license and all applicable third-party notices. When distributing executables, make the corresponding covered source including modifications available and tell recipients how to obtain it. Review [River LICENSE](https://github.com/riverqueue/river/blob/v0.51.2/LICENSE), [driver LICENSE](https://github.com/riverqueue/river/blob/v0.51.2/riverdriver/riverpgxv5/LICENSE), [MPL sections 3.1–3.3](https://www.mozilla.org/en-US/MPL/2.0/) and [Mozilla's FAQ](https://www.mozilla.org/en-US/MPL/2.0/FAQ/).

Inventory the enqueue API, worker, migrator, transitive dependencies and images independently. Bind notices and a matching source bundle or other verified source retrieval route to each release. Exercise retrieval as a recipient. Review modified upstream files and separately operated or bundled servers. [The existing notice collector](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/dev/security.py) alone does not demonstrate source availability. Assume no River Pro features.

## Bind the release and rollback window

Extend [manifest admission](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/dev/migrate/manifest.go), [packaging](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/dev/migrations.py), [the offline verifier](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/dev/evidence.py) and [release procedure](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/operations/release.md) together.

| Artifact | Preserve and verify |
| --- | --- |
| Migration manifest | Owner, expected login set, target, source revision, image and executable digests, ordered SQL hashes, verify.sql, River line, module version, target and migration hashes |
| Service release | Supported job kinds, argument versions, storage range, config schema and rollback target |
| Event and job evidence | Types, subjects, schema versions, destination bindings, retained event and job fixture digests and reader results |
| Worker policy | Queues, leader eligibility and compatible retention settings |
| Infrastructure profile | Expected stream and durable configuration, subscription start and filter, source generation, reply prefixes and qualified permissions |
| Recovery procedure | Supported histories, authorized actions, ordering of restore and reopening rules |
| Distribution | Per-executable notices, covered components and source access |

Serialize a schema change once per owner database while checking every affected command. Keep independent immutable OCI releases and the migration tool separate. Bind the migration executable, scan, notices, actual package and smoke to the same admitted evidence. Reject missing or changed artifacts and stale approvals even when SQL is identical. Promote tested digests with provenance, SBOM, signatures and trusted identity verification. An offline rehearsal key grants no production authority.

Allow additive upgrades only after exercising old and new readers and writers. Prove old work runs on new workers. Withhold an unknown kind from old leaders and incompatible events from required subscribers. Revert to the prior image and config only while it understands all retained work. After incompatible writes stop writers and repair forward. Preserve applied SQL history. Keep older event, receipt and job readers beyond the adjacent release window when recovery can still use them.
