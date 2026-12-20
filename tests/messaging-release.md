# Messaging release decision

**Hold promotion.** A verified [offline candidate](../docs/operations/release.md) is a test-only package. The following tables identify the records to inspect. Every owner decision remains open until the responsible team attaches results for the proposed digest. A missing, skipped or failed test blocks handoff. A listed test name alone establishes no result.

## Candidate checks

Run `just candidate SERVICE/COMMAND VERSION BASE` from the exact clean product commit. Preserve the tested tree, source and base revisions, run, attempt, tool versions, platform, application and migrator hashes, compatibility report and all signed attachments. Verify the intact directory with `just verify-evidence /absolute/path/to/candidate` from a trusted checkout. Access River files directly as a recipient using the [source instructions](../docs/operations/release.md#retrieve-corresponding-source).

From the template run `python3 -IB tests/compatibility/verify_candidate.py /absolute/path/to/candidate`. The rehearsal verifies the original, changes one item at a time in a disposable copy and verifies the restored copy. It checks the index digest, smoke, test result, recovery instructions, notice, signature and SBOM. Database and durable candidates add SQL, profile, role, tick substitution and River source controls where applicable. Keep a failed attempt separate from the successful candidate. Compare exact hosted results independently.

### Local worker rehearsal

On 20 December 2026 a disposable `--jobs` product at fixture commit `9523e0aa7989efca3046ebb8980e355c7f55bc21` completed `just candidate reminders/reminders v0.0.1 5c578c1fb319883d3b5c816b50bab1b8066c7480`. These IDs belong to a private fixture history. It used Go 1.27.5 on macOS arm64 with a Linux amd64 image under emulation. The worker inserted a reconciliation result keyed by job ID. A separate probe joined it to the completed River job and checked the result again after termination.

The run passed 131 ordinary and 131 race cases, installed two SQL migrations with the worker-only runtime role and River main at version 8, and sealed 777 attachments at OCI index `sha256:1c87fc8cfc8becb46c3e9cac8fae1c022619876c86bb4480b769de734e490f78`. The offline verifier matched five River Go modules per executable in 372 worker and 358 migration notice and source files. It refused all 14 alterations and accepted the restored copy. A fresh export also verified the same candidate after the task reader moved to the owner's internal package.

This rehearsal covers the jobs-only handoff. The [integrated local inventories](../docs/architecture/messaging/qualification.md#integrated-runs) cover the template and its disposable broker-backed processes. Broker-backed product candidates, a native release runner and the actual predecessor each need separate evidence.

## Six ADR 005 gates

| Gate | Candidate and disposable evidence to review | Remaining owner evidence |
| --- | --- | --- |
| 1. Preserve obligations | `TestBrokerlessExpiryRecovery`, `TestExhaustedPublicationRepair`, `TestMessagingPressure` | Demonstrate retention across cleanup, including cancelled, exhausted and completed repair sources. Approve measured storage, WAL, replay and disposition bounds. |
| 2. Maintenance leadership | `TestMixedMessagingReleases`, `TestBrokerlessExpiryRecovery/partial_registry` | Exercise every eligible old and new leader with retained kinds, dead claims and the deployed rescue and retention settings. |
| 3. Separate roles | `TestWorkerRoles`, `TestRiverMigration`, `TestRiverPrivileges`, manifest and smoke role | Recheck actual effective permissions and denied operations after upgrade. Rotate credentials and test new sessions with the approved trust chain. |
| 4. Replication and quarantine | `TestReplicatedDelivery`, `TestReconcileLostFinalDelivery`, `TestRedriveInterruption` | Repeat with deployment failure domains, independent disks, lost ACKs, lost advisories, restarted recovery and measured capture time before expiry. |
| 5. River distribution | Per-executable module checksums, licenses and recipient retrieval from the sealed candidate | Distribution reviewer checks exact published source access, modifications, notices, transitive components and separate servers. Record the decision. |
| 6. Failure matrix | [Named inventory](../dev/policy/messaging-tests.txt), `checks.json`, compatibility, smoke, retention and restore results | Close each applicable row below at the promised scope. Retain the actual predecessor, trust and approval material. |

## Minimum failure matrix

These are open evidence requests for the [repository matrix](README.md#minimum-failure-matrix). An owner can mark a row inapplicable only for a product that omits that promise. Record the scope and reason.

| Intervention | Evidence to attach or repeat |
| --- | --- |
| Unauthorized malformed request | Observe refusal before any protected body read, replay disclosure or business call. |
| Duplicate keys, unknown fields, second document and chunked limits | Check the exact-size positive control, stable failures above it and zero mutations. |
| Fail Catalog and replay | Observe the saved draft without another peer call, bounded new-work refusal and a responsive neighbor under load. |
| Equal and conflicting requests race | Count one decision and obligation. Confirm original reply and rejection of changed intent. |
| Lose the write reply | Read the authoritative state, retry the same key and verify the proven rollback case separately. |
| Producer rollback or failed enqueue | Inspect both records after rollback and after a successful offline commit. |
| Stop relay after PubAck | Inspect the surviving job and original bytes, destination and ID after retry outside deduplication. |
| Kill subscriber around commit | Require actual redelivery and a single local application, receipt and any mandatory follow-up. |
| Malformed message exhausts retries | Retrieve the quarantine record. Exercise authorized disposition and redrive of eligible originals only. |
| Provider accepts and reply is lost | Resolve the real provider reference, count actions and prevent premature inventory release. A simulator covers only its own interface. |
| Pause cache and Collector | Bound waits and prove continued authoritative results and recovery. Repeat with Redis before promising it. |
| Secret markers in 404, overload and RPC failures | Inspect source logs, traces, metrics, problem responses and the uploaded evidence before and after collection. |
| Turn over the maintenance leader | Inspect retained old, cancelled and discarded work before and after cleanup. |
| Delay a stale lease holder | Where leases are used, prove rejected old writes and accepted successor writes, including after failover. |
| Restore independent stores | Fence writers and sends. Compare owner exports with retained jobs, stream generations, receipts, cursors and provider outcomes. |
| Delay work across processes | Verify trace links, a single ingestion path, delivered backlog alert and resolution. |
| Delete a pagination boundary | Where promised, test ties through a second gateway and any advertised snapshot against the original revision. |
| Export and navigate signals | Check the Collector sink, traceparent, retry links, counts, redaction and bidirectional Grafana navigation. |
| Change content under the same ID | Verify no repeated effect, preserved conflict and independent reconciliation despite a missing advisory. |
| Drain active work | Record closed admission, completed joins or recoverable work, forced-exit bounds and successful restart. |

## Deployment owner record

Keep the deployment record separate from disposable and hosted evidence. Give each observation a date, owner, environment, exact digest, expected bound, intervention, positive control, measured result, residual risk and approval or refusal. Link to restricted operational records without putting credentials or customer data in a candidate.

1. Approve traffic shape, payloads, privacy, retention, access, capacity, latency, outage budget, RPO and RTO before qualification. Record topology, disk behavior and managed-service limits.
2. Authenticate the protected build, signer, registry, exact artifact and destination by digest. Rotate credentials. Prove alert delivery and resolution through the on-call path.
3. Measure replicated JetStream sync alternatives, node and leader loss, PostgreSQL failover after publication, orphan detection, useful catch-up under surge and neighbor latency. Record data loss and time to recovery against approved objectives.
4. Rehearse staggered restores at representative volume with external sends fenced. Resolve uncertain provider outcomes and missing history before reopening. Exercise the actual predecessor rollback before incompatible writes and forward repair afterward.
5. Attach the distribution review and owner decisions for each open gate. Reconsider storage, ordering or admission only when an agreed requirement or measured limit warrants it. Keep promotion on hold where evidence is missing.
