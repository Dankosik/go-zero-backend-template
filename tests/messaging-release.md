# Messaging release decision

**Hold promotion.** [Backend handoff](../docs/operations/release.md) records what ran; each owner supplies evidence for the proposed digest, topology and recovery window. Any missing, skipped or failed check blocks its claim—a test name alone proves no result.

## Backend checks

Run [repository checks](README.md) from the clean commit; attach revisions, tree, platform, run/attempt, tool versions, image digest/provenance/scans/smoke, migration package/roles/schema, notices and [source retrieval](../docs/operations/release.md#retrieve-corresponding-source). Review [retained readers](compatibility/messaging/README.md) and [local recovery](../docs/operations/restore.md#check-the-local-recovery-path): prove the actual predecessor runs on the expanded schema before promising rollback, stop incompatible readers pre-cutoff and repair forward afterward.

## Six ADR 005 gates

| Gate | Backend & disposable evidence | Remaining owner evidence |
| --- | --- | --- |
| 1. Preserve obligations | `TestBrokerlessExpiryRecovery`, `TestExhaustedPublicationRepair`, `TestMessagingPressure` | Retention across cleanup (cancelled/exhausted/completed repair sources); approved storage, WAL, replay, disposition bounds. |
| 2. Maintenance leadership | `TestWorkerRecovery`, `TestRetainedMessagingHistory`, `TestRetainedRiverHistory`, `TestBrokerlessExpiryRecovery/partial_registry` | All eligible old/new leaders tested with retained kinds, dead claims, deployed rescue/retention settings. |
| 3. Separate roles | `TestWorkerRoles`, `TestRiverMigration`, `TestRiverPrivileges`, migration + runtime logins | Grants/denials rechecked post-upgrade; rotated creds tested on fresh sessions with approved trust chain. |
| 4. Replication & quarantine | `TestInboxCommitSignals`, `TestReconcileLostFinalDelivery`, `TestReconcileUnverifiedHistory`, `TestRedriveInterruption` | [Replication/restore qualification](../docs/operations/restore.md#qualify-the-deployment): independent disks, lost ACKs/advisories, restarted recovery, capture time before expiry. |
| 5. River distribution | Per-executable deps, notices, source retrieval instructions | Distribution review of recipient access, modifications, notices, transitive components, separate servers; recorded decision. |
| 6. Failure matrix | [Local exercises](messaging.md), test/compatibility/smoke/retention results | Applicable matrix rows closed at promised scope; retained restore observations, predecessor, trust, approvals. |

## Minimum failure matrix

Close applicable rows of the [repository minimum failure matrix](README.md#minimum-failure-matrix) under these rules:

* Mark inapplicable **only** when the product omits that promise; record scope and reason.
* No local payment-provider integration is qualified—prove lost-reply reconciliation against the real provider with dispatch/compensation fenced.
* Repeat cache pause/recovery separately on **Redis** before advertising Redis compatibility.

## Deployment owner record

Keep separate from disposable/hosted evidence. Record **date, owner, environment, exact digest, expected bound, intervention, positive control, measured result, residual risk, approval/refusal** per observation (link restricted ops records; exclude creds/customer data):

1. Approve traffic shape, payloads, privacy, retention, access, capacity, latency, outage budget, RPO/RTO; record topology, disk behavior and managed-service limits.
2. Authenticate build, signer, registry, artifact and destination by digest; rotate creds; prove alert delivery and resolution via on-call.
3. Measure replicated JetStream sync options, node/leader loss, PG failover post-publication, orphan detection, surge catch-up and neighbor latency against loss/RTO goals.
4. Rehearse staggered restores at volume with sends fenced; resolve uncertain provider outcomes and missing history pre-reopen; test predecessor rollback pre-cutoff and forward repair afterward.
5. Attach distribution review and gate decisions; revisit storage/ordering/admission only on agreed requirements or measured limits; hold promotion wherever evidence is missing.
