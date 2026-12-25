# Messaging qualification and deployment handoff

[Messaging guide](README.md) · [Local checks](../../../tests/messaging.md) · [Release decision](../../../tests/messaging-release.md) · [Repository tests](../../../tests/README.md)

Observations apply only to tested revisions and conditions; no deployment or distribution is authorized. **Release decision — hold.** The [six ADR 005 release gates, full failure matrix, and deployment owner record](../../../tests/messaging-release.md) live in `tests/messaging-release.md`; executable commands live in [tests/messaging.md](../../../tests/messaging.md).

## Evidence tiers and verification discipline

| Tier | Scope and boundary |
| --- | --- |
| **Disposable processes** | Real PG + JetStream + example workers with separate logins falsifying design assumptions (single-session migration lock/resume, real `InsertTx`/maintenance grants, leader turnover with retained kinds, final claim pre-`Work` vs post-`PubAck`, consumer kill both sides of `COMMIT`, delayed seq 1 + exhausted seq 2 with lost advisory, ID conflicts inside/outside dedup, brokerless expiry, long broker outage under arrivals) |
| **Repository CI** | [Local/CI commands](../../../tests/messaging.md) & [CI policy](../../../.github/workflows/README.md); unit tests need no Docker; integration runs require deps, positive controls, and all selected checks; compatibility fixtures ([events](../../../tests/compatibility/events/), [jobs](../../../tests/compatibility/jobs/), [messaging](../../../tests/compatibility/messaging/README.md)) stay independent of current writers |
| **Deployment owner** | Real topology, failure domains, disk/sync (`sync_interval: always` vs alternative), PG replication/failover (checking orphaned events post-publish), managed limits, workload IDs & rotation, real sizes/throughput/surge/alerts, isolated restore on real volumes, provider reconciliation, real predecessor rollback, measured RPO/RTO |

**Two discipline rules:** (1) Read durable state over fresh primary connections, test the next caller/delivery, and **pair every refusal with a positive control** under matching conditions (HTTP status, log, pending count, or job state alone proves nothing). (2) **Close cases only on an independent read proving the outcome** (or a documented owner acceptance of residual risk) **plus one fresh, valid operation after recovery**.

## Dated local run and retired-test scope

**Focused local run — 21 December 2026** (macOS arm64, Go 1.27.5, disposable PostgreSQL 18.7, pinned NATS tools). Five `-race` test-package runs passed: `TestReconcileLostFinalDelivery`, `TestRetainedMessagingHistory`, `TestRetainedRiverHistory` (all 8 River states), `TestInboxCommitSignals` (rejected commit → delayed retry, uncertain → no ACK, next delivery → 1 Audit entry, conflict → quarantine), and `TestScopedIdentities` (observer cannot ACK). Split Orders commands ran expiry without broker creds then published on the original route; one approved redrive repaired the missed Audit delivery and a second was denied. Separately built service binaries ran **without** `-race`. Focused changes only; local runs establish no RPO, RTO, or rollback window ([restore qualification](../../operations/restore.md#qualify-the-deployment)).

| Earlier check | Surviving control & remaining owner cost |
| --- | --- |
| `TestReconcileLostFinalDelivery` | Kept: independent scan captures exhausted work with lost advisory & 0 pending, approves 1 redrive, verifies Audit entry, denies 2nd redrive; owner schedules & measures capture margin |
| `TestReplicatedDelivery` | Single-host cluster retired; `TestMessagingDraftDelivery` covers redelivery/duplicates and [`TestInboxCommitSignals`](../../../tests/resilience/subscriber_test.go) covers commit signals/conflicts; quorum, sync, replica recovery belong to deployment |
| `TestStaggeredRestore` | Local dump/broker backup/payment simulator retired; `TestReconcileUnverifiedHistory` exposes expired ranges & separates replacement streams; divergent restores need owner evidence & manual reconciliation; before adding payment caller verify reference inquiry & block duplicate sends/premature compensation |
| `TestMixedMessagingReleases` | Synthetic predecessor/review writer/test migration retired; [current readers](../../../tests/compatibility/messaging/README.md) cover saved replies, both Orders kinds, migrated quarantine/pending rows, `TestWorkerRecovery` covers leadership/unknown kinds, `TestRetainedRiverHistory` covers 8 River states/aliases/retry grants; only owner has real older binaries/cutoff |

## End-to-end barrier discipline

Build [Orders & Audit](../../../examples/messaging/), [Catalog](../../../examples/rpc/catalog/), and [Standalone](../../../examples/standalone/) from source against two provisioned DBs, separate logins, and a file-backed stream. Synchronize at exact barriers (incl. withholding real `COMMIT` reply)—never sleep/guess kills—and keep test controls and trusted test principals outside released binaries (never ship a client-controlled principal header).

| Step | Intervention | Evidence |
| --- | --- | --- |
| 1 | Stop JetStream | Orders API still accepts work |
| 2 | Race equal `K` on 2 replicas | 1 draft, 1 saved reply, 1 pub job (check optional expiry kind separately) |
| 3 | Mutate input under `K` | `422 idempotency_payload_mismatch`, original intact; separate mounted tests for both `409` codes |
| 4 | Stop Catalog, replay `K` | Original snapshot, 0 new peer calls |
| 5 | Submit `K2` | Bounded `503` refusal |
| 6 | Restore JetStream | Saved `E` reaches expected stream with exact original bytes |
| 7 | Kill relay post-`PubAck`, pre-completion | Stream entry present, River job unfinished |
| 8 | Replace relay & retry; revoke route ACL separately | Original destination, `E`, bytes confirmed; revoked route holds job |
| 9 | Kill Audit post-`COMMIT`, pre-ACK | 1 Inbox row + 1 Audit entry durable |
| 10 | Restart Audit | Real redelivery reaches same logical consumer |
| 11 | Republish outside dedup window | Distinct sequences, 1 effect, 1 required continuation |
| 12 | Start 2nd subscriber at agreed boundary | Its own single effect |
| 13 | Stop stores, call Standalone | Independent healthy serving |

Arm the relay barrier before restoring JetStream and hold Audit pulls until ready for the consumer fault (else Audit commits before relay finishes). Repeat with pre-`COMMIT` death, rollback, failed enqueue, and lost replies, counting actual mutations/continuations/deliveries (a unique display row hides duplicate work). Also verify quoted/repeated/invalid keys, revoked auth, unbound stale-price refusal, historical values post-edit, `500 outcome_unknown` vs pre-commit timeout, and unchanged Notes `409` mapping.

## Deployment handoff

**M29 stays open** (no production system selected). Start from [deployment owner record](../../../tests/messaging-release.md#deployment-owner-record), [backend handoff](../../operations/release.md), and [ADR 007](../../decisions/007-release.md). Owner supplies artifact identity, real predecessor, trust roots, registry, provider/operator identities, workload/latency/retention/recovery targets, privacy rules, outage budget, and RPO/RTO; measures disk/WAL growth, rollout connection reserves, replication/sync, failover, capture margins, neighbor replies, catch-up capacity, and restore loss; rotates creds; exercises alerts, provider reconciliation, and rollback cutoff; documents who controls approval files, worker creds, and SQL bypass paths; fences writes/sends wherever outcomes remain unproven.

Serialize schema changes once per owner across all commands; deploy compatible readers (incl. leaders and recovery tools) before writers; roll back only while prior image understands all retained work, else fence writers and repair forward while preserving SQL history and old decoders.

| Owner | Preserve and verify per release window |
| --- | --- |
| Service | Event types, subjects, job kinds, arg versions, storage range, destination bindings, retained reader results |
| Worker | Queues, leader eligibility, compatible retention/retry/rescue settings |
| Infrastructure | Stream & durable config, subscription start/filter, `stream_generation`, reply prefixes, qualified ACLs |
| Operator | Supported histories, authorized actions, restore order, provider reconciliation, reopening rules |
| Distributor | Artifact identity, per-executable notices, covered components, verified source access |

### River MPL 2.0 distribution checklist

River OSS and `riverpgxv5` are MPL 2.0; preserve starter MIT license and third-party notices. Review [`river/LICENSE`](https://github.com/riverqueue/river/blob/v0.51.2/LICENSE), [`riverpgxv5/LICENSE`](https://github.com/riverqueue/river/blob/v0.51.2/riverdriver/riverpgxv5/LICENSE), [MPL §§3.1–3.3](https://www.mozilla.org/en-US/MPL/2.0/), and [Mozilla MPL FAQ](https://www.mozilla.org/en-US/MPL/2.0/FAQ/):

* Inventory enqueue API, worker, migrator, transitive dependencies, and images **per executable**.
* Bind notices and matching covered source (incl. modified upstream files) or verified retrieval route to each release; review bundled/separately operated servers.
* **Exercise retrieval as a recipient**—a notice alone does not prove source availability.
