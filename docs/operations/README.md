# Operations and recovery

[Environment profiles](../../deploy/README.md) · [Trust setup](../development/trust.md) · [Diagnostics](diagnostics.md) · [Release handoff](release.md) · [Security](../../SECURITY.md) · [Failure matrix](../../tests/README.md)

Use [release handoff](release.md) for service images and migration packages, and [local cleanup](../../deploy/README.md#recovery) after interrupted runs. Local profiles check data behavior; production dashboards, delivery, and restore bounds belong to the deployment environment.

## Protected service runtime

[Runtime decisions](../decisions/foundation.md#protected-transports) · [Verification](../../tests/foundation.md#protected-runtime) · [Trust setup](../development/trust.md) · [Image handoff](release.md#identify-what-ran)

Use [Invitations](../../examples/invitations/internal/app/server.go) for authenticated HTTPS. Standalone, Quotes, and Rates serve anonymous loopback only (never proxy-expose); Notes integration uses test access rules only.

### Runtime settings and probes

Start [`examples/invitations/cmd/api`](../../examples/invitations/cmd/api/) with `-f <path>` ([sample](../../examples/invitations/cmd/api/invitations.yaml)) on read-only mounts; credentials, secrets, and CAs follow [trust setup](../development/trust.md).

* **Transport, limits & DB:** `ListenOn` (bracket IPv6) serves HTTP/1.1 over TLS 1.3 (SAN-verified); `TimeoutMillis`, `MaxConcurrent`, `MaxBytes`, `ShutdownWaitMillis` govern deadline, slots, body cap, and drain; `TeamID` binds one team (product owns links, membership, [access policy](../../tests/authorization.md)). One PostgreSQL pool/process — size `MaxConns` and grants ([PostgreSQL](../../internal/platform/postgres/README.md)) for overlapping replicas, clear `PG*`, run no DDL, mount no migration secret.
* **Telemetry:** Optional TLS 1.3 OTLP/HTTP via `Telemetry.{Enabled,Endpoint,CAFile,SampleRatio,ExportIntervalMs}` (off by default; requires `host:port`, PEM CA, `0 < SampleRatio <= 1`; collector failures drop batches without blocking serving/shutdown).
* **Probes:** Unauthenticated `GET /livez` (alive) and `GET /readyz` (shares admission, `<= 250 ms`, checks trust + authoritative DB read) on HTTPS. Bad tokens → `401` (readiness unchanged); trust/DB loss → `503`. Cache/collector stay outside readiness; confirm recovery with an authorized request.

| Protected routing condition | Status | Notes |
| --- | --- | --- |
| Missing/invalid credentials (unknown path or method) | `401` | Auth precedes routing |
| Verified caller, unknown path / unsupported method | `404` / `405` | `405` includes `Allow` |
| Drain, overload, or lost verification material | `503` | Fail closed |
| Unexpected verifier error | `500` | Check diagnostics before re-issuing tokens |

| Runtime log token / observation | Operator action |
| --- | --- |
| Nonzero startup: `configuration_invalid`, `trust_unavailable`, `listen_failed` | Keep prior instance serving; check paths, permissions, lifetimes, cert pair, and port outside logs. |
| DB startup/readiness failure | Check reachability → CA/SAN → role, grants, projection via fresh connection; never grant DDL. |
| `startup_canceled`, `startup_timeout` | Check supervisor events and dependency latency; confirm closed sessions before replacing. |
| `http_transport_error` / `redacted_log_message` | Verify protocol/trust from controlled client; native HTTP logs drop addresses/driver details, [`safelog`](../../internal/platform/runtime/safelog/log.go) replaces unclassified errors with `redacted_log_message`. |
| `stopping` → `users_done` → `postgres_closed` → `trust_closed` → `logger_closing` (exit `0`) | Verify last response and durable outcome independently (forced exit can omit final phases); correlate supervisor status, phase, revision, digest. |

* **Correlation (`op_ref`):** 16-hex hash of `(tenant, principal, operation, idempotency key)` — search sanitized stdout across replicas for attempts, PG phases, retries, and River jobs; if missing, query [read-only receipts](diagnostics.md#least-privilege-read-only-sql-access) on primary and confirm identity first.
* **Rotation & rollback:** Replace replicas per [trust refresh](../development/trust.md#key-certificate-and-secret-refresh) (overlapping roots, handshake, fresh DB session/login, real op, unary RPC DNS SANs + typed call; withdraw old instance before revoking access — sessions outlive credentials). Roll back to a prior digest only while trust, policy, and state stay compatible: if a newer version admitted records rejected by the older policy (e.g. a newly permitted recipient pattern), rollback preserves reads while replays fail closed with `403` until a compatible newer version restores replay without editing receipts. Incompatible receipt formats require pausing writes and [repairing forward](release.md#rollback-and-repair). Infra owns DNS, issuance, mounts, probes, monitoring, rollout, rollback approval, and grace periods.

## Signals and dashboards

See [application diagnostics](diagnostics.md) for the OTLP→Prometheus metric map, known gaps, PromQL/LogsQL/TraceQL queries, SQL views (`docs/operations/sql/`), and recovery transitions. Portable artifacts: [Grafana dashboard](observability/grafana-application-diagnostics.json), [Prometheus rules](observability/prometheus-rules.yaml), [`promtool` suite](observability/prometheus-rules-test.yaml), [read-only SQL views](diagnostics.md#least-privilege-read-only-sql-access).

Monitoring stack (Collector, Prometheus, VictoriaLogs, Tempo, Grafana, Alertmanager) and walkthrough: [observability](../technology.md#observability) (tail sanitized stdout once or use local OTLP logs; prevent duplicate ingestion). Never put entity IDs or raw errors in metric labels; absent metrics or queue depth never prove health, and alerts never authorize mutating side effects or releasing stock. Stop PG rollouts on target refusal or incomplete history ([PostgreSQL](../../internal/platform/postgres/README.md)).

## Lifecycle

* **Startup & readiness:** Validate settings first, register incrementally, unwind partial startup. Protected APIs enforce a **3s startup budget** (writable primary, schema, receipt lookup, privileges, listener handoff). Liveness = process runs; readiness = honors advertised ops (optional cache outage never fails readiness; dead workers never look ready via admin ports).
* **Graceful drain (`TERM`/`INT`):** Immediately fail `/readyz` and new ops (including on open sockets) with `503` while `/livez` stays `200`; close listener (transport errors expected); drain in-flight work in one shared budget; join handlers before closing clients, flushing telemetry, and releasing pools; leave unfinished durable work recoverable and report deadline exhaustion. After forced exit, inspect sessions and reconcile unknown commits on primary under original scope, intent, and key — never infer rollback from a lost reply.
* **Protected HTTPS shutdown sizing (ms):** Let `T = TimeoutMillis`, `H = min(T, 1000)` (wrap-up overlaps active work; late sockets still need TLS handshake + headers). [`ValidateHTTPS`](../../internal/platform/web/serve.go) enforces:
  * `ShutdownWaitMillis >= max(T + 500, 1000 + 2 * H) + 550 + 1000` (`550` poll/jitter, `1000` cleanup) → minimums **`4550`** (`T = 1000`), **`7050`** (`T = 5000`); update older configs first.
  * Common check: `ShutdownWaitMillis >= T + 2000`; peer cap starts at `25` (reserves `>= 50` for caller); local anonymous commands keep `4s` (incl. `1s` prep).
  * Supervisor deadline must exceed process budget + withdrawal/scheduling/cleanup margin ([shutdown budgeting](../patterns/research/graceful-shutdown.md#how-much-time-is-enough), [retirement capacity](../patterns/research/graceful-shutdown.md#deciding-whether-to-retire-another-replica)).

## Database and cache incidents

Inspect [surviving evidence](../architecture/messaging/recovery.md) before retrying deliveries; if any store rolled back in time, run [independent restore](restore.md). Rehearsals: [real process checks](../../tests/data.md#process-failures).

* **Database unavailable:** Compare readiness/liveness/acquire failures vs server sessions and blockers; check DB, primary state, grants, login rules, cert chain. A successful request restores readiness without restart; reconcile uncertain commits on primary under original key.
* **Cache unavailable:** Separate trust root, IP SAN, and ACL errors from timeouts; keep app ready on optional cache failure; track origin starts, rejections, write capacity; disable reuse on uncertain clock/history; keep admission limits; rotate cache namespaces after history discontinuity.
* **Credential cutover:** Test fresh connections per login before switching ([refresh matrix](../development/trust.md#key-certificate-and-secret-refresh)); existing DB sessions outlive password changes; single-password cutover needs a planned readiness gap; keep prior credentials until verified.
* **Lost data:** Fence writes, restore in isolation, reconcile with owners before opening traffic.

## Incident decisions

| Symptom | First action | Safe recovery condition |
| --- | --- | --- |
| Publication backlog grows | Check broker, stream limits, worker health, oldest job; throttle new obligations before storage fills. | Resume with original IDs, verify backlog age drops, reconcile exhausted jobs. |
| Max delivery attempts reached | Locate retained payload or quarantine copy before expiry; identify failing schema/handler. | Repair and [redrive under original logical consumer](../patterns/research/dead-letter-handling.md#safe-redrive-and-disposition); verify ledger and downstream effects. |
| Payment result unknown | Query provider by stable identity; keep stock reserved while unresolved. | Record verified result and emit next event once locally. |
| Cache outage | Bound origin concurrency, bypass cache where safe, watch dependency pressure. | [Restore traffic gradually](../patterns/research/bulkhead.md#a-faster-store-can-overload-its-neighbors); verify keys, freshness, latency, errors. |
| Broken deployment | Stop rollout; preserve backlog, images, migration records, evidence. | Roll back only to a binary compatible with current writes and pending events. |

Restore data, dedupe ledgers, and publication obligations consistently — reconcile external effects before enabling replay (restored consumers can receive already-applied messages). Rehearse [isolated restore](../technology.md#deployment-and-recovery) and record RTO/RPO before claiming production objectives.
