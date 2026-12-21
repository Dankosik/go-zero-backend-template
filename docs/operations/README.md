# Operations and recovery

[Environment profiles](../../deploy/README.md) · [Security](../../SECURITY.md) · [Failure matrix](../../tests/README.md)

Use the [backend handoff and recovery guide](release.md) for service images and migration packages. Follow the [local cleanup procedure](../../deploy/README.md#recovery) after interrupted runs. The local profile implements the data checks below. Production dashboards, delivery and restoration measurements depend on the deployment environment.

## Protected service runtime

[Runtime decisions](../decisions/foundation.md#protected-transports) · [Verification](../../tests/foundation.md#protected-runtime) · [Image handoff](release.md#identify-what-ran)

**Select the executable first.** Standalone, Quotes and Rates remain anonymous on `127.0.0.1`. Never publish them through a proxy. The [protected Notes command](../../tests/adoption/testdata/notes/cmd/protected/main.go) is a disposable integration fixture. It reads one note under a short-lived test credential. Use its TLS, admission and shutdown code with the product's own verifier, authorization, schema and operation checks. A local profile cannot enable network exposure. The fixture cannot select plaintext or local mode.

### Inputs and ownership

The [container check](../../tests/integration/protected_test.go) builds the executable for the Docker engine architecture. It runs `/app -f /config/service.yaml` as 65532:65532 on a read-only filesystem. Grant that identity read access to these files only. The test publishes one random host loopback port to exercise a second network namespace. The dedicated bridge permits outbound traffic. A deployment owner must separately restrict network access.

| Input in the tested YAML | Operating meaning |
| --- | --- |
| `ListenOn: 0.0.0.0:8443`, `TLS.CertFile: /config/server.crt`, `TLS.KeyFile: /config/server.key` | HTTPS, HTTP/1.1 and TLS 1.3. Clients verify the server name or IP SAN against their approved root. An IPv6 listener uses brackets. |
| `TimeoutMillis: 1000`, `MaxConcurrent: 4`, `MaxBytes: 4096`, `ShutdownWaitMillis: 4550` | Per-handler deadline, shared admission slots, body limit for decoders and total time from signal. `GET /v1/note` accepts no body. |
| `TokenFile: /config/token` | Test-only JSON contains a bearer token generated with `crypto/rand.Text()` and `expires` in Unix seconds. Replace the file atomically. Missing or expired trust blocks startup or withdraws readiness. No production issuer, background refresh or login is installed. |
| `Postgres.Address: postgres.test:5432`, `Database: notes`, `User: notes_app`, `MaxConns: 4` | One pool, up to four sessions per process. The TLS DNS name must match the configured host. Check [connection limits and grants](../../internal/platform/postgres/README.md) with old and new processes active together. |
| `Postgres.PasswordFile: /config/password`, `Postgres.CAFile: /config/postgres.crt` | SCRAM password and explicit database CA. Clear ambient `PG*` variables. Provision and [migrate](release.md#postgresql-artifacts) separately with `notes_migrator`. The API receives no migration secret. |

Use regular files on responsive read-only mounts. The three-second startup deadline covers database acquisition, first query and the handoff to serving. File reads require a working filesystem. The API performs no DDL. It scans the same scoped title as the operation, accepting a missing row. A verified caller gets the stored title or 404. The other Notes fixture exercises transactional edits and optional Valkey. Orders exercises replay. Neither fixture's business rules belong in the shared runtime. The startup query preserves the underlying error. A blocked or disconnected store reports unavailability. Check privileges or schema on an access failure. The command never prints the driver error. A PostgreSQL connection timeout while the startup deadline is still live reports `postgres_unavailable`. Only exhaustion of the startup budget reports `startup_timeout`.

### Probes, failures and recovery

Check `GET /livez` and `GET /readyz` over the same HTTPS socket without a user credential. Liveness reports process availability. Readiness shares admission, has at most 250 ms and checks current verification material and the authoritative read. A malformed caller credential returns 401 without changing readiness. Unavailable trust or database access gives 503 on the affected operation. Test a real authorized request after recovery. Keep cache and collector availability outside this routing promise.

Protected routing errors follow the same admission and authentication rules. An unknown path or unsupported method returns 401 for a caller without valid credentials. A verified caller receives 404 or 405 respectively. Only the 405 includes `Allow`. During drain, overload or loss of verification material, both paths return 503. An unexpected verifier error returns 500. Check service diagnostics before requesting fresh credentials.

| Observation | Operator action |
| --- | --- |
| Nonzero startup exit with `configuration_invalid`, `trust_unavailable` or `listen_failed` | Keep the previous instance serving. Check file spelling, permissions, credential lifetime, certificate pair and port ownership. Inspect the approved inputs outside logs. |
| `postgres_unavailable`, `postgres_trust_failed` or `postgres_access_failed` | Check reachability, then CA and SAN, then role, grants and actual projection with a fresh connection. Do not grant DDL. |
| `startup_canceled` or `startup_timeout` | Check supervisor events and dependency latency. Confirm closed sessions before admitting a replacement. |
| `http_transport_error` | Inspect client protocol and trust from a controlled client. Native HTTP logs suppress addresses and driver details. The stock zrpc start path still emits raw bind failures. Protect its logs and requalify before exposing an RPC command. |
| `stopping` followed by `users_done`, `postgres_closed`, `logger_closing` and exit 0 | Check the last response and durable outcome independently. A forced exit can omit any final message. Correlate supervisor status, last completed phase, process revision and image identity. |

**Size HTTPS shutdown from the signal.** All values below are milliseconds. Let `T = TimeoutMillis` and `H = min(T, 1000)`. The fixed wrap-up overlaps active requests. A connection accepted just before listener closure can still need a TLS handshake and header read. Use the longer of the following bounds.

- An admitted operation and its response need `T + 500`.
- Wrap-up, handshake and headers need `1000 + 2 × H`.

[ValidateHTTPS](../../internal/platform/web/serve.go) requires that longer bound plus 550 for shutdown polling including jitter and 1000 for cleanup. The minimum is 4550 at T = 1000 and 7050 at T = 5000. Update older HTTPS settings before replacing the process. The common server check still requires `ShutdownWaitMillis >= TimeoutMillis + 2000`. A peer cap starts at 25 and reserves at least 50 for the caller. Local anonymous commands keep their four-second budget. Infrastructure adds withdrawal time and a safety margin for scheduling and actual cleanup. Recheck both during rollouts.

On TERM or INT withdraw new work, including requests on open connections. While reachable, liveness stays 200 and readiness and new operations return 503. After listener closure a transport failure is expected. Join handlers before closing dependencies. Reconcile an unknown commit under the original authorized scope, intent and key on the primary. Never infer rollback from a lost reply.

**Rotate by replacement.** Establish overlapping roots where needed. Mount the new pair, expected names and role-specific credentials on a candidate. Verify an independent handshake and fresh database session under each login, plus an actual operation. For the optional unary pair, check both approved workload DNS SANs and a typed call. Withdraw the old instance before revoking old access. Established sessions can outlive a credential. Keep the prior digest on failure only while its current trust and persisted state remain compatible. Otherwise pause affected writes and [repair forward](release.md#rollback-and-repair). Infrastructure owns DNS, issuance, mounts, probes, monitoring, rollout, rollback approval and external grace periods.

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
