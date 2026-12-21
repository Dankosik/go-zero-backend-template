# Operations and recovery

[Environment profiles](../../deploy/README.md) · [Security](../../SECURITY.md) · [Failure matrix](../../tests/README.md)

Use the [backend handoff and recovery guide](release.md) for service images and migration packages. Follow the [local cleanup procedure](../../deploy/README.md#recovery) after interrupted runs. The local profile implements the data checks below. Production dashboards, delivery and restoration measurements depend on the deployment environment.

## Database and cache incidents

For a delivery incident, [inspect the surviving publisher and subscriber evidence](../architecture/messaging/recovery.md) before retrying. Follow the [independent restore procedure](restore.md) if any store has moved back in time.

* **Database unavailable.** Compare readiness, liveness, connection and acquisition failures with server-side sessions and blockers. Check the configured database, primary state, grant changes, login rules and certificate chain. A new successful request should restore readiness without a process restart. Investigate an uncertain commit through the same authorized key on the primary.
* **Cache unavailable.** Check the configured trust root, IP SAN and ACL separately from network timeouts. Keep the application ready when only optional reuse fails. Monitor actual source starts, rejections and remaining capacity for writes. Disable reuse if the clock bound or history is uncertain. Retain the same admission limits.
* **Credential rotation.** Prepare new files and trust roots through the operator's secret channel. Test a new connection under each required identity. An existing database session can survive a password change. With only one password coordinate a cutover and plan for a readiness gap. Replace processes deliberately, verify new connections and remove previous access. Keep the prior authorized set available for recovery until the cutover is confirmed.
* **Shutdown.** On TERM expect new work and readiness to stop before liveness. Wait for admitted work, then inspect client close phases and process exit. The local one-second preparation interval is part of the four-second process budget. Keep the supervisor deadline beyond that budget with room for cleanup. A stuck handler or socket can outlive a graceful attempt. After forced exit check sessions and reconcile commands on a new process. Verify the same intent and one durable result.

See the [real process checks](../../tests/data.md#process-failures) for the scope of the rehearsal. Recovery from lost data also requires fencing writes, an isolated restore and reconciliation with the owner before opening traffic. Change cache namespaces after a discontinuity in source history.

## Signals and dashboards

For PostgreSQL inspect the [role and migration procedure](../../internal/platform/postgres/README.md). Startup, pool pressure, query outcomes and migration errors use bounded diagnostic categories. Stop rollout on target refusal or incomplete history. Keep administrative investigation outside public logs. Restore the last compatible application only after checking current data and grants.

The optional profile uses Collector, Prometheus, VictoriaLogs, Tempo and Grafana. Collect Go application metrics and traces via OTLP/HTTP. Use local OTLP logs or tail sanitized production stdout once. In the [production reference](../technology.md#observability), Prometheus evaluates rules and Alertmanager delivers notifications. Exercise the [operator walkthrough](../technology.md#operator-walkthrough) and check for duplicate ingestion.

| Dashboard | Questions it must answer |
| --- | --- |
| Services overview | Which build is serving, which replicas are ready and what is failing? |
| HTTP | How do request rate, latency, failures, overload and cancellations change by route? |
| RPC | Which peer and operation consume the budget or return errors? Are [retries delaying recovery](../patterns/research/retry-with-backoff.md#detecting-delayed-recovery)? |
| PostgreSQL | Are pool waits, saturation, query time or transaction age growing? |
| Valkey or Redis | Are misses, errors, fallback load and latency changing independently? |
| JetStream | Which consumer is behind, redelivering or approaching retention limits? |
| Outbox | How old is the oldest unsent event? Which jobs have exhausted attempts? |
| Inbox | Are duplicates, rejected payloads or transaction failures rising? |
| Jobs | Which queues are delayed, retrying, discarded or running too long? |
| Go runtime | Are memory, goroutines or garbage collection costs growing? |

Queue depth alone cannot tell an operator whether an old message is stuck. Define service-specific age objectives, remaining capacity and escalation ownership. Never put event IDs, order IDs, user IDs or raw errors into metric labels.

## Lifecycle

Start only after validating required settings. Acquire and register resources incrementally. Unwind partial startup. Liveness answers whether the process can run. Readiness answers whether it can honor the advertised operation. An optional cache outage must not block a healthy authoritative path. A dead worker must not appear ready because its admin port responds.

On shutdown, withdraw readiness, stop accepting new requests and pulls, drain in-flight work within one shared budget, then close clients, flush telemetry and release pools. Do not close a resource underneath a running handler. Leave unfinished durable work eligible for recovery and report deadline exhaustion.

The graceful shutdown study shows how to [budget for overlapping work](../patterns/research/graceful-shutdown.md#how-much-time-is-enough) and [check capacity before the next retirement](../patterns/research/graceful-shutdown.md#deciding-whether-to-retire-another-replica).

## Incident decisions

| Symptom | First action | Safe recovery condition |
| --- | --- | --- |
| Publication backlog grows | Check broker reachability, stream limits, worker health and oldest job. Limit new obligations before storage fills. | Resume with original IDs, verify backlog age falls and reconcile exhausted jobs. |
| Maximum delivery attempts reached | Locate the retained payload or quarantine copy before expiry. Identify the failing schema or handler. | Repair and [redrive under the original logical consumer](../patterns/research/dead-letter-handling.md#safe-redrive-and-disposition). Verify ledger and downstream effects. |
| Payment result unknown | Find the provider operation by stable identity. Keep stock reserved while the outcome is unresolved. | Record a verified result and issue the appropriate next event exactly once in local state. |
| Cache outage | Bound origin concurrency, bypass cache where safe and monitor dependency pressure. | [Restore traffic gradually](../patterns/research/bulkhead.md#a-faster-store-can-overload-its-neighbors) and verify keys, freshness, latency and error rates. |
| Broken deployment | Stop the rollout and preserve backlog, images, migration records and evidence. | Roll back only to a binary able to honor current writes and pending events. |

Restore data, deduplication ledgers and publication obligations consistently. A restored consumer can receive messages whose effects already occurred. Reconcile external effects before permitting replay. Rehearse the [isolated restore sequence](../technology.md#deployment-and-recovery) and record recovery time and data-loss bounds before claiming a production objective.
