# Messaging release decision

**Hold promotion.** The [backend handoff](../docs/operations/release.md) identifies what was built and checked. Each owner must supply evidence for the proposed digest, topology and recovery window. A missing, skipped or failed required check blocks the corresponding claim. A listed test name alone establishes no result.

## Backend checks

From the exact clean commit, use the [repository checks](README.md#developer-and-release-checks) for the affected commands. Keep source and base revisions, tested tree, platform, run, attempt and tool versions with the reports. Review the selected commands and tests in `out/reports/`. For a built image inspect its identity, provenance, scans and smoke results in `out/reports/images/SERVICE/COMMAND/`. Include the actual migration package, roles and verified schema for a database owner. Check notices and exercise [source retrieval](../docs/operations/release.md#retrieve-corresponding-source) for each distributed executable.

Inspect the [retained readers](compatibility/messaging/README.md) and [local recovery controls](../docs/operations/restore.md#check-the-local-recovery-path) separately. Preserve the original event, job, receipt and recovery formats for as long as a product can retry, replay or restore them. Prove the actual predecessor can run against the expanded schema before promising rollback. Stop incompatible readers before the first incompatible write. After that cutoff, suspend affected writes and repair forward.

## Six ADR 005 gates

| Gate | Backend and disposable evidence to review | Remaining owner evidence |
| --- | --- | --- |
| 1. Preserve obligations | `TestBrokerlessExpiryRecovery`, `TestExhaustedPublicationRepair`, `TestMessagingPressure` | Demonstrate retention across cleanup, including cancelled, exhausted and completed repair sources. Approve measured storage, WAL, replay and disposition bounds. |
| 2. Maintenance leadership | `TestWorkerRecovery`, `TestRetainedMessagingHistory`, `TestRetainedRiverHistory`, `TestBrokerlessExpiryRecovery/partial_registry` | Exercise every eligible old and new leader with retained kinds, dead claims and the deployed rescue and retention settings. |
| 3. Separate roles | `TestWorkerRoles`, `TestRiverMigration`, `TestRiverPrivileges`, manifest and smoke role | Recheck actual effective permissions and denied operations after upgrade. Rotate credentials and test new sessions with the approved trust chain. |
| 4. Replication and quarantine | `TestInboxCommitSignals`, `TestReconcileLostFinalDelivery`, `TestReconcileUnverifiedHistory`, `TestRedriveInterruption` on disposable infrastructure | [Qualify replication and restore](../docs/operations/restore.md#qualify-the-deployment) with independent disks, lost ACKs, lost advisories, restarted recovery and measured capture time before expiry. |
| 5. River distribution | Per-executable dependencies, notices and corresponding source instructions | Distribution reviewer checks recipient access, modifications, notices, transitive components and separate servers. Record the decision. |
| 6. Failure matrix | [Named inventory](../dev/policy/messaging-tests.txt), actual test, compatibility, smoke and retention results | Close each applicable row below at the promised scope. Retain restore observations, the actual predecessor, trust and approval material. |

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
| Provider accepts and reply is lost | Keep dispatch and compensation fenced while uncertain. Resolve the original reference with the actual provider, count actions and prevent premature release. No local payment integration is qualified. |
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

Keep the deployment record separate from disposable and hosted evidence. Give each observation a date, owner, environment, exact digest, expected bound, intervention, positive control, measured result, residual risk and approval or refusal. Link to restricted operational records without putting credentials or customer data in the handoff.

1. Approve traffic shape, payloads, privacy, retention, access, capacity, latency, outage budget, RPO and RTO before qualification. Record topology, disk behavior and managed-service limits.
2. Authenticate the protected build, signer, registry, exact artifact and destination by digest. Rotate credentials. Prove alert delivery and resolution through the on-call path.
3. Measure replicated JetStream sync alternatives, node and leader loss, PostgreSQL failover after publication, orphan detection, useful catch-up under surge and neighbor latency. Record data loss and time to recovery against approved objectives.
4. Rehearse staggered restores at representative volume with external sends fenced. Resolve uncertain provider outcomes and missing history before reopening. Exercise the actual predecessor rollback before incompatible writes and forward repair afterward.
5. Attach the distribution review and owner decisions for each open gate. Reconsider storage, ordering or admission only when an agreed requirement or measured limit warrants it. Keep promotion on hold where evidence is missing.
