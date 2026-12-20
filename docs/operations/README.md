# Operations and recovery

[Environment profiles](../../deploy/README.md) · [Security](../../SECURITY.md) · [Failure matrix](../../tests/README.md)

Use the [candidate and recovery guide](release.md) for stateless images and the [local cleanup procedure](../../deploy/README.md#recovery) after interrupted runs. The following operating model for durable services remains planned. Record actual commands, alert thresholds, service owners and restoration measurements when each module ships.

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
