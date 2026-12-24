# Operations and recovery

[Environment profiles](../../deploy/README.md) · [Security](../../SECURITY.md) · [Failure matrix](../../tests/README.md)

Use the [backend handoff and recovery guide](release.md) for service images and migration packages. Follow the [local cleanup procedure](../../deploy/README.md#recovery) after interrupted runs. The local profile implements the data checks below. Production dashboards, delivery and restoration measurements depend on the deployment environment.

## Protected service runtime

[Runtime decisions](../decisions/foundation.md#protected-transports) · [Verification](../../tests/foundation.md#protected-runtime) · [Image handoff](release.md#identify-what-ran)

Use [Invitations](../../examples/invitations/internal/app/server.go) for an authenticated HTTPS service. Standalone, Quotes and Rates accept anonymous loopback traffic. Never expose them through a proxy. The Notes integration harness supplies test access rules only.

### Inputs and ownership

Start the [API](../../examples/invitations/cmd/api/) with `-f` and an explicit path to the [settings](../../examples/invitations/cmd/api/invitations.yaml). Replace the local endpoints, example team and identity settings. Restrict network access and mount only the inputs the runtime identity needs.

| Input | Operating meaning |
| --- | --- |
| `ListenOn`, `TLS.CertFile`, `TLS.KeyFile` | HTTPS, HTTP/1.1 and TLS 1.3. Clients verify the server name or IP SAN against their approved root. An IPv6 listener uses brackets. |
| `TimeoutMillis`, `MaxConcurrent`, `MaxBytes`, `ShutdownWaitMillis` | Per-handler deadline, shared admission slots, body limit for decoders and total time from signal. Leave enough time for a write and commit. |
| `Identity.Issuer`, `Identity.CAFile`, `Identity.ClientID`, `Identity.Audience` | Approve the issuer, trust root, requesting client and target API. Verify access tokens and issuer key refresh. Keep the test issuer outside the product. |
| `TeamID` | Bind the server to one team. The product owns account links, membership and [access policy](../../tests/authorization.md). |
| `Postgres.Address`, `Database`, `User`, `MaxConns` | One pool per process. Check the TLS name, [connection limits and grants](../../internal/platform/postgres/README.md) with old and new processes active together. |
| `Postgres.PasswordFile`, `Postgres.CAFile` | SCRAM password and explicit database CA. Clear ambient `PG*` variables. Provision and [migrate](release.md#postgresql-artifacts) separately. The API receives no migration secret. |
| `Telemetry.Enabled`, `Endpoint`, `CAFile`, `SampleRatio`, `ExportIntervalMs` | Optional TLS 1.3 OTLP/HTTP export for traces and metrics. Disabled by default. When enabled, requires a `host:port` target, regular PEM CA file and `0 < SampleRatio <= 1`. Collector failures drop batches and never block serving or shutdown. |

Use regular files on responsive read-only mounts. The three-second startup budget covers initial database checks and the handoff to serving. Verify the writable primary, schema, receipt lookup and required privileges with the application login. The API performs no DDL.

### Probes, failures and recovery

Check `GET /livez` and `GET /readyz` over the same HTTPS socket without a user credential. Liveness reports process availability. Readiness shares admission, has at most 250 ms and checks current verification material and the authoritative read. A malformed caller credential returns 401 without changing readiness. Unavailable trust or database access gives 503 on the affected operation. Test a real authorized request after recovery. Keep cache and collector availability outside this routing promise.

Protected routing errors follow the same admission and authentication rules. An unknown path or unsupported method returns 401 for a caller without valid credentials. A verified caller receives 404 or 405 respectively. Only the 405 includes `Allow`. During drain, overload or loss of verification material, both paths return 503. An unexpected verifier error returns 500. Check service diagnostics before requesting fresh credentials.

| Observation | Operator action |
| --- | --- |
| Nonzero startup exit with `configuration_invalid`, `trust_unavailable` or `listen_failed` | Keep the previous instance serving. Check file spelling, permissions, credential lifetime, certificate pair and port ownership. Inspect the approved inputs outside logs. |
| Database startup or readiness failure | Check reachability, then CA and SAN, then role, grants and actual projection with a fresh connection. Do not grant DDL. |
| `startup_canceled` or `startup_timeout` | Check supervisor events and dependency latency. Confirm closed sessions before admitting a replacement. |
| `http_transport_error` | Inspect client protocol and trust from a controlled client. Native HTTP logs suppress addresses and driver details, and the allowlisting [logx writer](../../internal/platform/runtime/safelog/log.go) replaces unclassified framework bind or error messages with `redacted_log_message`. |
| `stopping` followed by `users_done`, `postgres_closed`, `trust_closed`, `logger_closing` and exit 0 | Check the last response and durable outcome independently. A forced exit can omit any final message. Correlate supervisor status, last completed phase, process revision and image identity. |

**Size HTTPS shutdown from the signal.** All values below are milliseconds. Let `T = TimeoutMillis` and `H = min(T, 1000)`. The fixed wrap-up overlaps active requests. A connection accepted just before listener closure can still need a TLS handshake and header read. Use the longer of the following bounds.

* An admitted operation and its response need `T + 500`.
* Wrap-up, handshake and headers need `1000 + 2 × H`.

[ValidateHTTPS](../../internal/platform/web/serve.go) requires that longer bound plus 550 for shutdown polling including jitter and 1000 for cleanup. The minimum is 4550 at T = 1000 and 7050 at T = 5000. Update older HTTPS settings before replacing the process. The common server check still requires `ShutdownWaitMillis >= TimeoutMillis + 2000`. A peer cap starts at 25 and reserves at least 50 for the caller. Local anonymous commands keep their four-second budget. Infrastructure adds withdrawal time and a safety margin for scheduling and actual cleanup. Recheck both during rollouts.

On TERM or INT withdraw new work, including requests on open connections. While reachable, liveness stays 200 and readiness and new operations return 503. After listener closure a transport failure is expected. Join handlers before closing dependencies. Reconcile an unknown commit under the original authorized scope, intent and key on the primary. Never infer rollback from a lost reply.

**Correlate retries and lost replies across replicas.** Every idempotent create operation computes a deterministic 16-hex `op_ref` from `(tenant_id, principal_id, operation, idempotency_key)` without storing or logging the raw key or recipient. Search sanitized stdout by `op_ref` to see the original attempt (`op_outcome=unknown` or `created`), PostgreSQL phases (`acquire`, `membership`, `write`, `replay`, `commit`), retries on another replica (`op_outcome=replayed`, `replayed_race`, `mismatch`, or `denied`) and River follow-up attempts (`river attempt` with `job_id`, `op_ref` and `exhausted`). When logs or spans are missing, query `app.request_receipt` on the primary and match `left(encode(sha256(convert_to('v1|' || tenant_id || '|' || principal_id || '|' || operation || '|' || idempotency_key, 'UTF8')), 'hex'), 16)`.

**Rotate by replacement.** Establish overlapping roots where needed. Mount the new pair, expected names and role-specific credentials on a candidate. Verify an independent handshake and fresh database session under each login, plus an actual operation. For the optional unary pair, check both approved workload DNS SANs and a typed call. Withdraw the old instance before revoking old access. Established sessions can outlive a credential. Keep the prior digest on failure only while its current trust, business policy and persisted state remain compatible: if a newer version admitted records rejected by the older policy (for example a newly permitted recipient pattern), rolling back leaves existing reads intact while replays for those records fail closed with 403 until a compatible newer version restores replay without manual receipt edits. For incompatible receipt formats, pause affected writes and [repair forward](release.md#rollback-and-repair). Infrastructure owns DNS, issuance, mounts, probes, monitoring, rollout, rollback approval and external grace periods.

## Database and cache incidents

For a delivery incident, [inspect the surviving publisher and subscriber evidence](../architecture/messaging/recovery.md) before retrying. Follow the [independent restore procedure](restore.md) if any store has moved back in time.

* **Database unavailable.** Compare readiness, liveness, connection and acquisition failures with server-side sessions and blockers. Check the configured database, primary state, grant changes, login rules and certificate chain. A new successful request should restore readiness without a process restart. Investigate an uncertain commit through the same authorized key on the primary.
* **Cache unavailable.** Check the configured trust root, IP SAN and ACL separately from network timeouts. Keep the application ready when only optional reuse fails. Monitor actual source starts, rejections and remaining capacity for writes. Disable reuse if the clock bound or history is uncertain. Retain the same admission limits.
* **Credential rotation.** Prepare new files and trust roots through the operator's secret channel. Test a new connection under each required identity. An existing database session can survive a password change. With only one password coordinate a cutover and plan for a readiness gap. Replace processes deliberately, verify new connections and remove previous access. Keep the prior authorized set available for recovery until the cutover is confirmed.
* **Shutdown.** On TERM expect new work and readiness to stop before liveness. Wait for admitted work, then inspect client close phases and process exit. The local one-second preparation interval is part of the four-second process budget. Keep the supervisor deadline beyond that budget with room for cleanup. A stuck handler or socket can outlive a graceful attempt. After forced exit check sessions and reconcile commands on a new process. Verify the same intent and one durable result.

See the [real process checks](../../tests/data.md#process-failures) for the scope of the rehearsal. Recovery from lost data also requires fencing writes, an isolated restore and reconciliation with the owner before opening traffic. Change cache namespaces after a discontinuity in source history.

## Signals and dashboards

Start with [application diagnostics and safe recovery](diagnostics.md) for the exact OTLP-to-Prometheus metric map, known telemetry gaps, LogsQL/TraceQL queries, least-privilege read-only SQL checks (`docs/operations/sql/`), and recovery command transitions.

Portable application artifacts shipped beside these instructions:

* [Application diagnostics Grafana dashboard](observability/grafana-application-diagnostics.json) (importable JSON using `${datasource}` and `$job`, covering readiness, unknown outcomes, HTTP, RPC, PostgreSQL pools/operations, and River workers)
* [Prometheus alerting rules](observability/prometheus-rules.yaml) and [`promtool` verification suite](observability/prometheus-rules-test.yaml)
* [Install read-only diagnostic views](diagnostics.md#least-privilege-read-only-sql-access) for [receipts](sql/request_receipt_by_op_ref.sql), [River](sql/river_backlog.sql), [mail](sql/mail_backlog.sql), [Inbox](sql/inbox_diagnostics.sql), [payments](sql/payments_saga.sql) or [inventory](sql/inventory_saga.sql). Install only the matching Outbox definition for the publisher.

For PostgreSQL inspect the [role and migration procedure](../../internal/platform/postgres/README.md). Startup, pool pressure, query outcomes and migration errors use bounded diagnostic categories. Stop rollout on target refusal or incomplete history. Keep administrative investigation outside public logs. Restore the last compatible application only after checking current data and grants.

The monitoring profile uses Collector, Prometheus, VictoriaLogs, Tempo and Grafana. Collect Go application metrics and traces via OTLP/HTTP (`service.name` maps to `job` and opaque per-process `service.instance.id` maps to `instance` under Prometheus `UnderscoreEscapingWithSuffixes`). Use local OTLP logs or tail sanitized production stdout once. In the [production reference](../technology.md#observability), Prometheus evaluates rules and Alertmanager delivers notifications. Exercise the [operator walkthrough](../technology.md#operator-walkthrough) and check for duplicate ingestion.

| Area | Questions it must answer | Primary available source |
| --- | --- | --- |
| Services overview | Which replicas are ready, what is failing, and are unknown commits or exhausted jobs occurring? | Application OTLP metrics (`/readyz`, `db_commit_outcomes_total`, `jobs_attempts_total`), deployment image metadata |
| HTTP | How do request rate, latency, access refusals, overload, dependency failures and cancellations change by route? | Application OTLP metrics (`http_server_*`, `access_decisions_total`, `idempotency_outcomes_total`, `http_degraded_responses_total`), LogsQL, Tempo |
| RPC | Which peer and operation consume the budget, hit overload or return access or dependency errors? Are [retries delaying recovery](../patterns/research/retry-with-backoff.md#detecting-delayed-recovery)? | Application OTLP metrics (`rpc_server_*`, `rpc_client_*`), LogsQL, Tempo |
| PostgreSQL | Are pool waits, saturation, query time, SQL errors or unknown commits growing? | Application OTLP metrics (`db_pool_*`, `db_operations_total`, `db_operation_duration_seconds`, `db_commit_outcomes_total`), LogsQL, infrastructure `postgres_exporter` |
| Valkey or Redis | Are misses, errors, fallback load and latency changing independently? | Display cache LogsQL (`cache_*` outcomes), origin DB/RPC panels, infrastructure Valkey/Redis exporter |
| JetStream | Which consumer is behind, redelivering or approaching retention limits? | Infrastructure NATS/JetStream exporter and `nats` CLI (never rely on `AckFloor` or `num_pending=0` alone) |
| Outbox | Which retained jobs lack a publish confirmation or require a decision? | OTLP attempts, LogsQL and publisher views for [Orders](sql/outbox_orders.sql), [Invitations](sql/outbox_invitations.sql) and [Payments](sql/outbox_payments.sql) |
| Inbox | Are duplicates, rejected payloads, quarantine cases, reconciliation gaps or transaction failures rising? | Inbox LogsQL (`inbox_*`), `inbox.receive` spans, [inbox_diagnostics.sql](sql/inbox_diagnostics.sql), `inbox-reconcile`, `inbox-redrive` |
| Jobs and mail | Which queues are delayed, retrying, discarded, stranded in `dispatching` or expired on mandatory notices? | Application OTLP metrics (`jobs_attempts_total`, `jobs_attempt_duration_seconds`), LogsQL (`river attempt`), [river_backlog.sql](sql/river_backlog.sql), [mail_backlog.sql](sql/mail_backlog.sql), `mail-recover` |
| Go runtime | Are memory, goroutines or garbage collection costs growing? | Infrastructure container/host metrics (not emitted by `internal/platform/telemetry` today) |

Queue depth and metric absence alone cannot tell an operator whether an old message is stuck, a worker crashed before recording uncertainty, or a mandatory notice expired. Define service-specific age objectives, remaining capacity and escalation ownership. Never put event IDs, order IDs, payment IDs, delivery IDs, user IDs or raw errors into metric labels, and never treat an aggregate alert as authorization to retry an external side effect or release reserved stock.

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
