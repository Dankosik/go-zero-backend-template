# Messaging qualification record

These observations describe earlier revisions. Recheck the selected code, deployment and artifacts for any new claim. No deployment or distribution has been authorized.

**Release decision — hold.** The [six gates and whole failure matrix](../../../tests/messaging-release.md) require deployment evidence. Use the [deployment handoff](#deployment-handoff) to scope that separate decision. See [running the checks](../../../tests/messaging.md) for reproduction.

## Recovery scope after simplification

The backend protects work committed to surviving owner databases and recoverable broker history. The [operator](../../operations/restore.md#qualify-the-deployment) must separately exercise the deployed topology, independent backups and real provider. If evidence is insufficient, disputed work can stay blocked indefinitely. The local checks establish no recovery time, loss budget or rollback window.

| Earlier check | Surviving control and remaining cost |
| --- | --- |
| `TestReconcileLostFinalDelivery` | Keep the independent scan. A missing last advisory can hide exhausted work with no pending count for that message. The test also authorizes one local repair, checks the committed Audit entry and refuses a second redrive. Schedule the scan and measure its capture margin before originals expire. |
| `TestReplicatedDelivery` | The single-host cluster is retired. The check above retains missing-delivery recovery. `TestMessagingDraftDelivery` exercises actual redelivery and a physical duplicate. [TestInboxCommitSignals](../../../tests/resilience/subscriber_test.go) checks the broker signal and persisted effect for a failed, uncertain or successful Inbox commit and a conflicting delivery. Only a deployment exercise can establish quorum behavior, sync policy and replica recovery across the selected failure domains. |
| `TestStaggeredRestore` | Retire the local dump, broker backup and payment simulator. `TestReconcileUnverifiedHistory` keeps expired ranges visible and separates replacement streams. Recovery after divergent restores requires surviving owner evidence and manual reconciliation. The simulator had no payment caller outside its own test. Before adding one, verify inquiry by original reference and prevent repeat sends and premature compensation during uncertainty. |
| `TestMixedMessagingReleases` | Retire the synthetic predecessor, review writer and test-only migration. [Current readers](../../../tests/compatibility/messaging/README.md) still process saved replies, both stored Orders job kinds and migrated quarantine and pending rows. `TestWorkerRecovery` covers leadership and unknown kinds. `TestRetainedRiverHistory` keeps a fixture review kind to check all eight River states, alias support and retry permissions. Only the product owner has the real older binaries, settings and write cutoff. |

**Focused local run, 21 December 2026.** On macOS arm64 with Go 1.27.5, disposable PostgreSQL 18.7 and the pinned NATS tools, `TestReconcileLostFinalDelivery` and `TestRetainedMessagingHistory` passed with the Go race detector on the test packages. The split Orders commands processed expiry without broker credentials, then published the saved event on the original route. One approved redrive repaired the missed Audit delivery. A second request was denied. Separately built commands ran without race instrumentation. These observations cover the focused changes only.

The same two tests passed again during integration with the retained River and subscriber checks on 21 December. With the race detector enabled, `TestRetainedRiverHistory` passed all eight states. In `TestInboxCommitSignals`, a rejected commit triggered a delayed retry and an uncertain result sent no acknowledgement. The next delivery committed one Audit entry and the conflicting copy ended in quarantine. `TestScopedIdentities` verified that the observer could not acknowledge the delivery itself.

## Deployment handoff

**M29 stays open.** No production system was selected. Start from the [deployment record](../../../tests/messaging-release.md#deployment-owner-record). The deployment owner supplies a protected artifact identity, actual predecessor, trust roots, registry, provider and operator identities. Attach workload and latency targets, recovery and retention windows, privacy constraints, outage budget, RPO and RTO before using local settings.

Measure actual disk and WAL growth, connection reserves through rollout, replication and sync policy, node and database failover, detection and capture deadlines, timely neighbor replies, spare catch-up capacity and residual loss after independent restore. Rotate credentials, exercise alerts and provider reconciliation, and repeat the rollback cutoff. The local repair tools rely on trusted approval files and restricted worker credentials. Record who controls those credentials and who can bypass the command with SQL access. Obtain the distribution review for every affected executable. Keep writes and external sends fenced wherever the surviving outcomes cannot be proven or explicitly dispositioned.
