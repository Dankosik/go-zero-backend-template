# Application diagnostics and safe recovery

[Operations overview](README.md) · [Observability decision](../decisions/006-observability.md) · [Release handoff](release.md) · [Independent restore](restore.md)

When a worker stops before recording a result, check the stored obligation and any evidence from the provider. Use the steps below to choose a safe action and verify the outcome.

**Before taking action**

1. **Absence of a metric never proves absence of work.** Stopped workers, missing River leaders, stranded `dispatching` rows after a crash, expired mandatory cancellation notices whose River job completed, and missed final JetStream deliveries produce zero failure metric increments. Always check PostgreSQL read-only state before declaring a queue healthy.
2. **An aggregate alert never authorizes a mutation.** Prometheus alerts and Grafana panels tell an operator where to look. They never authorize retrying an email send, issuing another payment charge, or releasing reserved inventory.
3. **Restrict correlation data.** Keep raw keys, addresses, payloads, tokens and unfiltered errors out of the reports. Do not put individual IDs in metric labels or alert annotations. The restricted database views expose the identifiers needed to locate one delivery, reservation, payment or event. Limit access to the authorized support team.

## Portable artifacts and ownership boundary

Copy the artifacts for the capabilities the product uses. The [SQL files install views](#least-privilege-read-only-sql-access) under the schema owner. On-call staff query the installed views. The environment owner configures ingestion, retention, routing and access. An application can start while monitoring is unavailable.

| Artifact | Purpose | What the product owns | What the environment owner supplies |
| --- | --- | --- | --- |
| [grafana-application-diagnostics.json](observability/grafana-application-diagnostics.json) | Importable Grafana 13.x dashboard using `${datasource}` and `$job` | Copy as-is; keep metric/label names aligned with adopted `internal/platform` packages | Grafana deployment, Prometheus datasource, folder/RBAC, VictoriaLogs and Tempo drilldown links |
| [prometheus-rules.yaml](observability/prometheus-rules.yaml) | Verified Prometheus alerting rules for emitted OTLP metrics | Copy and tune thresholds, ratios, and `for:` durations for rules marked `tuning_required: product` | Prometheus 3.x OTLP ingestion or Collector remote write, rule loading, Alertmanager routing, paging, and silences |
| [prometheus-rules-test.yaml](observability/prometheus-rules-test.yaml) | `promtool test rules` suite proving firing, zero false alerts on normal traffic, and resolution | Update whenever product-tuned thresholds change | CI or deployment rule checks before loading rules |
| [sql/request_receipt_by_op_ref.sql](sql/request_receipt_by_op_ref.sql) | Read-only receipt check by 16-hex `op_ref` | Keep aligned with `app.request_receipt` | Least-privilege read-only DB session |
| [sql/river_backlog.sql](sql/river_backlog.sql) | Leader presence and non-completed River jobs without `args` | Use with any River worker service | Scheduled or on-call read-only DB check |
| [sql/mail_backlog.sql](sql/mail_backlog.sql) | Open mail deliveries, stranded `dispatching` (even with `uncertain_since IS NULL`), and optional mandatory expired notices | Set `app.mandatory_mail_source_kinds` for required notices (for example `appointment_cancellation`) | Read-only DB role and operator `mail-recover` custody |
| [Orders](sql/outbox_orders.sql), [Invitations](sql/outbox_invitations.sql) and [Payments](sql/outbox_payments.sql) | Retained Outbox work for each publisher | Select the correct publisher schema and repair command | Read-only access to the selected view and separately authorized JetStream recovery |
| [sql/inbox_diagnostics.sql](sql/inbox_diagnostics.sql) | Reconciliation coverage, open gaps, quarantine cases, and active redrives without raw payloads | Pair with `inbox-reconcile` and `inbox-redrive` | Scheduled `inbox-reconcile` execution and read-only DB role |
| [sql/payments_saga.sql](sql/payments_saga.sql) and [sql/inventory_saga.sql](sql/inventory_saga.sql) | Separate read-only views correlating open payments and held stock reservations | Correlate by `(tenant_id, reservation_id, order_id, payment_id, outcome_event_id)` | Separate least-privilege read-only roles per database |

## Signal authority and OTLP translation

Different questions require different evidence layers. Use the weakest layer that can narrow the failure, and the authoritative layer to prove state before acting.

| Operator question | Prometheus metrics | LogsQL (sanitized stdout) and Tempo traces | PostgreSQL read-only state and external provider |
| --- | --- | --- | --- |
| Is a service overloaded, refusing access, or failing a dependency? | Primary (`http_server_requests_total`, `access_decisions_total`, `rpc_*_calls_total`, `http_degraded_responses_total`) | Confirms exact `code`, `access_reason`, `bearer/browser authentication` `outcome`, `rpc client` `peer`, and child trace | Only needed when `outcome_unknown` occurred |
| Is PostgreSQL waiting on a pool slot or failing SQL execution? | Primary (`db_pool_connections`, `db_pool_empty_wait_seconds_total`, `db_pool_acquire_canceled_total`, `db_operations_total`, `db_commit_outcomes_total`) | Confirms `phase`, `outcome`, `cause`, pool stats, and `op_ref` on the affected request | `app.request_receipt` proves commit after `outcome_unknown`; server blockers require DBA role |
| Did a River worker exhaust attempts or panic? | Primary for completed attempts (`jobs_attempts_total`, `jobs_attempt_duration_seconds`) | `river attempt` adds bounded `reason`, `job_id`, `attempt`/`max_attempts`, `overdue_ms`, and `op_ref`; span `river.attempt` links retries | Required to inspect stuck `running` jobs, missing leader, or unattempted backlog |
| Is a mail delivery or payment uncertain, stranded in `dispatching`, or holding stock? | Cannot prove (crash or expired cancellation leaves zero error increments) | Narrows attempt history by `op_ref` and `reason` (`mail_unconfirmed`, `payment_unconfirmed`, etc.) | **Authoritative**: `mail_backlog.sql`, `payments_saga.sql`, `inventory_saga.sql`, `mail-recover inspect`, `payment-recover inspect`, and read-only provider verification |
| Where did an Outbox → JetStream → Inbox event break? | Attempts via `jobs_attempts_total{job_queue="publish"}` and the broker exporter | `river attempt`, `outbox.publish`, `inbox.receive` and `inbox_*` | Publisher-specific view, retained stream and generation, subscriber coverage, quarantine and local decision |

### Verify the dashboard and alerts

Load the [rules](observability/prometheus-rules.yaml) into the Prometheus instance queried by Grafana. A first observation can already be one, so a rate or increase graph can stay at zero even while an alert is active. Check the alert state and absence of telemetry separately. Service startup does not depend on these checks.

To test with Prometheus and promtool 3.5.5 on PATH, run the following from the repository root with a local Docker daemon. The extra `promtest` build tag enables the live check. The ordinary integration command omits it.

```sh
promtool check rules docs/operations/observability/prometheus-rules.yaml
promtool test rules docs/operations/observability/prometheus-rules-test.yaml
go test -race -count=1 -tags=integration,promtest -run '^TestPrometheusLiveDashboardAndRules$' ./tests/contract
```

Check routing and delivery to the intended on-call channel in the target environment.

### Exact OTLP to Prometheus metric map

[telemetry.Start](../../internal/platform/telemetry/telemetry.go) attaches two resource attributes: `service.name` and an opaque per-process 32-hex `service.instance.id`. Under Prometheus 3.x default OTLP translation (`otlp.translation_strategy: UnderscoreEscapingWithSuffixes`) and the OpenTelemetry Collector `prometheusremotewrite` exporter:

- `service.name` translates to label `job`, and `service.instance.id` translates to label `instance` (preventing multi-replica cumulative counter collisions and separating per-replica gauges).
- All Go instruments embed `_total` or `_seconds` in their name and omit OTel `unit`, so Prometheus preserves the exact names below without duplicating suffixes.
- Dotted OTel attribute keys translate to underscore Prometheus labels (`http.route` → `http_route`, `db.phase` → `db_phase`, `job.exhausted` → `job_exhausted`). If an environment enables `NoUTF8EscapingWithSuffixes`, quote dotted labels in PromQL accordingly.
- OpenTelemetry Go counters emit a new attribute combination only on its first increment (starting at `1` instead of `0`). On stock Prometheus 3.x without zero-sample synthesis, `increase(m[5m])` evaluates to `0` for a single `[1, 1]` occurrence; [prometheus-rules.yaml](observability/prometheus-rules.yaml) therefore pairs `increase(m[5m]) > 0` with `(m unless max_over_time(m[1h] offset 5m)) > 0` so single rare events fire immediately, resolve after 5 minutes, and avoid false alerts across brief collector outages.

| OTel instrument and Prometheus name | Type and unit | Prometheus labels (plus `job`, `instance`) | Emitting package |
| --- | --- | --- | --- |
| `http_server_requests_total` | Counter (requests) | `http_request_method`, `http_route`, `http_response_status_code`, optional `error_type` | [web](../../internal/platform/web/metrics.go) |
| `http_server_duration_seconds` (`_bucket`, `_sum`, `_count`) | Histogram (seconds) | `http_request_method`, `http_route`, `http_response_status_code` | [web](../../internal/platform/web/metrics.go) |
| `access_decisions_total` | Counter (decisions) | `caller_kind`, `access_reason` | [web](../../internal/platform/web/metrics.go) |
| `idempotency_outcomes_total` | Counter (outcomes) | `op_outcome`, plus `http_route` (HTTP) or `rpc_service`, `rpc_method` (RPC) | [web](../../internal/platform/web/metrics.go), [peer](../../internal/platform/peer/trace.go) |
| `http_degraded_responses_total` | Counter (responses) | `http_route`, `degraded` | [web](../../internal/platform/web/metrics.go) |
| `rpc_server_calls_total` | Counter (calls) | `rpc_service`, `rpc_method`, `rpc_grpc_status_code`, optional `access_reason` | [peer](../../internal/platform/peer/trace.go) |
| `rpc_server_duration_seconds` (`_bucket`, `_sum`, `_count`) | Histogram (seconds) | `rpc_service`, `rpc_method`, `rpc_grpc_status_code` | [peer](../../internal/platform/peer/trace.go) |
| `rpc_client_calls_total` | Counter (calls) | `rpc_peer`, `rpc_service`, `rpc_method`, `rpc_grpc_status_code`, `rpc_outcome` | [rpcclient](../../internal/platform/peer/rpcclient/trace.go) |
| `rpc_client_duration_seconds` (`_bucket`, `_sum`, `_count`) | Histogram (seconds) | `rpc_peer`, `rpc_service`, `rpc_method`, `rpc_outcome` | [rpcclient](../../internal/platform/peer/rpcclient/trace.go) |
| `db_operations_total` | Counter (operations) | `db_phase`, `db_outcome`, `db_cause` | [postgres](../../internal/platform/postgres/diagnostics.go) |
| `db_operation_duration_seconds` (`_bucket`, `_sum`, `_count`) | Histogram (seconds) | `db_phase`, `db_outcome`, `db_cause` | [postgres](../../internal/platform/postgres/diagnostics.go) |
| `db_commit_outcomes_total` | Counter (commits) | `db_outcome` | [postgres](../../internal/platform/postgres/diagnostics.go) |
| `db_pool_connections` | Gauge (connections) | `db_pool_role` (`app` or `worker`), `state` (`acquired`, `idle`, `constructing`, `max`) | [postgres](../../internal/platform/postgres/diagnostics.go) |
| `db_pool_acquire_canceled_total` | Counter (cancels) | `db_pool_role` | [postgres](../../internal/platform/postgres/diagnostics.go) |
| `db_pool_empty_wait_seconds_total` | Counter (seconds) | `db_pool_role` | [postgres](../../internal/platform/postgres/diagnostics.go) |
| `jobs_attempts_total` | Counter (attempts) | `job_queue`, `job_kind`, `job_outcome`, `job_exhausted` | [jobs](../../internal/platform/jobs/client.go) |
| `jobs_attempt_duration_seconds` (`_bucket`, `_sum`, `_count`) | Histogram (seconds) | `job_queue`, `job_kind`, `job_outcome` | [jobs](../../internal/platform/jobs/client.go) |

### Known telemetry gaps

The earlier design notes in [messaging operations](../architecture/messaging/operations.md#minimum-signals-and-data-protection) and [operations overview](README.md#signals-and-dashboards) proposed additional signals that are **not** emitted as OTel metrics by the current codebase. Do not build alert rules on missing metric names; use the actual available signals instead:

| Surface | Not emitted in OTLP metrics today | What to use instead right now |
| --- | --- | --- |
| Inbox consumer | No `messaging_inbox_*` OTel counters | LogsQL on `inbox_*` events (`inbox_quarantined`, `inbox_uncertain`, `inbox_ack_uncertain`, `inbox_retry`, `inbox_duplicate`), `inbox.receive` spans, worker `db_pool_*` metrics, and [sql/inbox_diagnostics.sql](sql/inbox_diagnostics.sql) |
| Queue age, leader, and reconciliation gauges | No `messaging_publish_oldest_unresolved_seconds`, `messaging_job_overdue_seconds`, `messaging_quarantine_open` or `messaging_reconciliation_*` gauges | Query the installed River, mail, publisher and Inbox views. Compare with `overdue_ms` in worker logs. |
| Bearer `401` rejections | [bearer.go](../../internal/platform/identity/bearer/bearer.go) emits `http_server_requests_total{http_response_status_code="401", error_type="unauthorized"}` and `bearer authentication` logs without calling `web.ObserveAccess` | Filter `http_server_requests_total{http_response_status_code="401"}` and LogsQL `content:"bearer authentication"` (`missing`, `ambiguous`, `invalid`, `expired`) |
| Valkey or Redis display cache | No OTel cache counters in [redis/display](../../internal/platform/redis/display/cache.go) | LogsQL on `<operation>` `outcome` (`cache_hit`, `cache_miss`, `cache_bypass`, `cache_stale`, `cache_failed`, `cache_set_failed`), infrastructure Valkey exporter, and origin DB/RPC panels |
| Go runtime and build metadata | No `go_goroutines`/`go_memstats_*` or `service.version` in `telemetry.Start` | Infrastructure container/host metrics and deployment image digest metadata attached at the Collector |
| PostgreSQL server and JetStream broker internals | Intentionally out of application OTLP | Infrastructure `postgres_exporter` and NATS/JetStream exporter |

## HTTP and RPC: access refusal vs overload vs dependency failure

Use the HTTP and RPC rows of [grafana-application-diagnostics.json](observability/grafana-application-diagnostics.json) first, then drill down into VictoriaLogs and Tempo by `trace` and `op_ref`.

| Failure class | HTTP Prometheus selector | RPC server selector | RPC client selector | Logs and next safe action |
| --- | --- | --- | --- | --- |
| **Access refusal** (caller or policy denial) | `http_server_requests_total{http_response_status_code=~"401\|403"}` and `access_decisions_total{access_reason=~"missing_caller\|caller_kind_denied\|peer_denied\|delegation_denied\|action_denied\|resource_denied\|replay_denied"}` | `rpc_server_calls_total{rpc_grpc_status_code=~"PermissionDenied\|Unauthenticated"}` or `access_reason=~".*_denied\|missing_caller"` | `rpc_client_calls_total{rpc_outcome="denied"}` | Search LogsQL `content:"bearer authentication"`, `content:"browser authentication"`, or `access_reason:*`. Do not restart servers or loosen auth; check caller token, scope, tenant membership, or revoked access. |
| **Overload or drain** (local admission full) | `http_server_requests_total{http_route!="/readyz", http_response_status_code="503", error_type="unavailable"}` | `rpc_server_calls_total{rpc_grpc_status_code="ResourceExhausted"}` (carries trailer `write-outcome: uncommitted`; draining returns `Unavailable` with `write-outcome: uncommitted`) | `rpc_client_calls_total{rpc_outcome="overloaded"}` | Check `/readyz` panel and stderr lifecycle phases (`phase=stopping` means graceful drain). If not draining, correlate with `db_pool_connections` and `http_server_duration_seconds` to find what holds concurrency slots. |
| **Dependency or permission source failure** | `http_server_requests_total{http_route!="/readyz", error_type=~"dependency_unavailable\|timeout\|invalid_reply"}`, `access_decisions_total{access_reason=~"source_unavailable\|source_timeout"}`, and `http_degraded_responses_total` | `rpc_server_calls_total{rpc_grpc_status_code=~"Unavailable\|DeadlineExceeded", access_reason=~"\|allowed\|source_unavailable\|source_timeout"}` | `rpc_client_calls_total{rpc_outcome=~"unavailable\|timeout\|budget_exhausted\|failed"}` | Note `rpc_outcome="budget_exhausted"` means the caller had no deadline reserve left before dialing the peer (check upstream latency before blaming the peer). For `source_unavailable`, check JWKS or membership DB. |
| **Unknown write outcome** | `http_server_requests_total{error_type="outcome_unknown"}` and `idempotency_outcomes_total{op_outcome="unknown"}` | `idempotency_outcomes_total{rpc_method!="", op_outcome="unknown"}` | `rpc_client_calls_total{rpc_outcome=~"timeout\|unavailable"}` on a write without `write-outcome: uncommitted` | Search LogsQL by `op_ref:<16-hex>` across replicas. If logs are absent, run [sql/request_receipt_by_op_ref.sql](sql/request_receipt_by_op_ref.sql) on the primary. Only retry the exact original request under the same `Idempotency-Key`. |

Example LogsQL queries for VictoriaLogs (sanitized stdout):

```text
content:"http request" AND (code:"dependency_unavailable" OR code:"unavailable" OR code:"outcome_unknown")
content:"http request" AND op_ref:"0123456789abcdef"
content:"rpc client" AND outcome:in("unavailable", "timeout", "overloaded", "budget_exhausted", "denied")
```

Note that [Quotes](../../examples/rpc/quotes/internal/handler/quotehandler.go) is an anonymous loopback example that maps upstream errors to plain `503 unavailable`; all protected services (`invitations`, `booking`, `payments`, `inventory`, `orders`, `browser-confirm`, `delegation`, `calculations`) use `dependency_unavailable` for dependency failures so `error_type` separates admission saturation (`unavailable`) from dependency failures (`dependency_unavailable`).

## PostgreSQL: pool wait vs operation error

Never treat a pool acquire wait as a broken SQL query, and never raise `MaxConns` above the cluster budget before checking what holds active leases.

1. **Identify pool wait saturation (caller waited for a slot):**
   - Watch `db_pool_connections{db_pool_role=~"app|worker"}` per `(job, instance)`: `acquired == max` means in-flight queries hold every slot; `constructing > 0` with `idle == 0` means slow TCP/TLS/SCRAM handshakes or `AfterConnect` checks block slot creation.
   - Watch `rate(db_pool_empty_wait_seconds_total[5m])`, `rate(db_pool_acquire_canceled_total[5m])`, and `db_operations_total{db_phase="acquire", db_outcome="unavailable", db_cause="deadline"}` (`postgres.ErrAcquireTimeout`).
   - Compare `db_operation_duration_seconds_bucket{db_phase="acquire"}` against `write` and `commit`.
2. **Identify operation errors (caller had a slot, SQL or commit failed):**
   - Group technical failures by `(db_phase, db_outcome, db_cause)`. Exclude expected application outcomes such as `not_found` when investigating database errors.
     - `db_cause="57014"` (`QueryCanceled`) or `deadline` on `write`/`lookup`: slow query or lock hold exceeded `SET LOCAL statement_timeout` or request deadline.
     - `db_cause="55P03"` (`LockNotAvailable`): row/table lock wait exceeded `SET LOCAL lock_timeout`.
     - `db_cause=~"40001|40P01"`: serialization failure or deadlock (`ErrCommitAborted`, safe rollback confirmed).
     - `db_cause="42501"` or `target`: revoked privilege, non-primary server, or wrong role (`postgres.ErrTarget`).
     - `db_cause=~"connection|trust"`: network break, closed backend, or TLS certificate mismatch.
   - Watch `db_commit_outcomes_total{db_outcome="outcome_unknown"}`: the network dropped or timed out after `COMMIT` dispatch.
3. **Verify persisted state after `outcome_unknown`:**
   - Correlate `op_ref` in sanitized stdout (`content:"postgres" AND op_ref:"<16-hex>"`).
   - In a read-only transaction on the primary, set `app.op_ref` locally and query `diagnostics.request_receipt_by_op_ref` as shown [below](#least-privilege-read-only-sql-access). A short reference helps find a candidate. Confirm identity with the service before acting. An authorized retry with the original key can recover the saved response. Check the actual delivery or publication separately.

## River and mail: stalled work, exhausted attempts and uncertain delivery

### Step 1: Check active worker metrics and logs

- Check `BackendRiverJobExhausted` and `BackendRiverJobPanic`, and the River row of [grafana-application-diagnostics.json](observability/grafana-application-diagnostics.json).
- Query VictoriaLogs for the exact bounded `reason`, `job_id`, `overdue_ms`, and `op_ref`:

```text
content:"river attempt" AND queue:"mail" AND (outcome:in("failed", "cancelled", "panic") OR exhausted:true)
```

Remember: `jobs_attempts_total` records only finished attempts. If the mail worker died, lost its River leader, crashed after provider acceptance before committing `Tx 2`, or completed a job by cancelling an expired mandatory notice, metrics will show zero errors.

### Step 2: Run least-privilege read-only backlog SQL

Run [sql/river_backlog.sql](sql/river_backlog.sql) first to verify `leader_present = true` and inspect `oldest_due`, `longest_running`, and non-completed jobs without exposing `river_job.args`.

Then run [sql/mail_backlog.sql](sql/mail_backlog.sql) in a read-only transaction. For products with mandatory notices (such as `appointment_cancellation` in the Appointments adoption product), set `app.mandatory_mail_source_kinds` so expired required notices stay visible even though River marked the job `completed`:

```sql
BEGIN TRANSACTION READ ONLY;
SET LOCAL app.mandatory_mail_source_kinds = 'appointment_cancellation';
\i docs/operations/sql/mail_backlog.sql
COMMIT;
```

### Step 3: Classify dangerous mail states and hand off to `mail-recover`

Always run `mail-recover -f <recover.yaml>` with `action: "inspect"` first to obtain a single-snapshot report with sanitized `last_error_code`, `had_uncertain`, `within_send_window`, `within_dedupe_window`, `scope_matches`, `hash_matches`, `eligible`, `job_state`, and `job_attempt`. Copy those exact observed values into `expected_*` on any mutating approval (`0400` or `0600` regular file, unique `decision_id`).

| Observed backlog / `inspect` state | What it proves | Why the next step is safe | Next command (`mail-recover`) |
| --- | --- | --- | --- |
| `status = 'dispatching'`, **`uncertain_since IS NULL`**, `had_uncertain = true` | Worker recorded `Tx 1` before calling the provider, then crashed or failed `Tx 2` after the provider may have accepted the message. `effective_uncertain` falls back to `last_attempted_at` / `first_attempted_at`. | If `job_state = 'running'`, mutating actions fail closed (`ErrRunning`). Wait for River `JobRescuer` + `DispatchSettleWait` (15s). Plain `retry` is refused; only provider-verified confirmation or an eligible within-window `retry_idempotent` is permitted. | Check provider under `dedupe_scope` and `delivery_id` tag. If accepted, run `confirm_accepted` with `require_provider_check: true` (read-only `OperatorMail` key verifies `GET /emails/{id}` tag match, zero extra POSTs). Otherwise use `retry_idempotent` only if `within_send_window`, `within_dedupe_window`, `scope_matches`, `hash_matches`, and `eligible` are all true. |
| `status = 'cancelled'`, `cancel_reason = 'expired'` on a mandatory notice (`job_state = 'completed'`) | Worker passed `send_by` before any uncertain send (`had_uncertain = false`) and completed the River job with zero provider calls. Metrics showed `job_outcome="success"`. | `had_uncertain = false` proves no provider request is in flight or unconfirmed. Checking `replacement_delivery_id` avoids duplicate replacements; `reissue` freezes the old row and inserts one new delivery atomically. | Confirm `eligible = true` and current recipient in product records, then approve one `reissue` with `expected_status: "cancelled"`, `expected_job_state: "completed"`, and a future `reissue_send_by`. Track the returned `replacement_delivery_id` to `accepted`. |
| `status IN ('pending', 'retryable')`, `had_uncertain = false`, `job_state = 'discarded'` | Confirmed pre-send refusal (`401`/`403`/`429`/pre-send dial or TLS failure) exhausted River attempts with zero provider acceptance. | `had_uncertain = false` establishes zero uncertain provider acceptance. Fix the root cause (API key, domain, rate limit, or contact) before re-enabling the job. | Before `send_by`: approve `retry` (`JobRetryTx` with `max_attempts + 1`). Past `send_by`: approve `dispose` or `reissue`. |
| `status = 'needs_reconciliation'` or `uncertain` outside replay window | Automatic dispatch stopped because replay could duplicate an accepted email. | `retry` and `retry_idempotent` are refused. Reconcile in the original `dedupe_scope` first. | `confirm_accepted` (`require_provider_check: true`), `dispose` (with `dependent_outcome` and `evidence_ref`), or `reissue` with `risk_acknowledged: true` only when the product owner accepts duplicate risk. |
| `status = 'accepted'` (or closed by `dispose`/`reissue` with accepted replacement) | Terminal settled delivery. | Zero rows returned by `mail_backlog.sql` — no operator action required. | None. |

See [mail recovery](../../internal/platform/mail/recover/README.md) for the full decision matrix and `mail_recovery_outcome_unknown` idempotent replay rules.

## Outbox and Inbox: locate where event delivery broke

When a producer committed a business write but the downstream consumer has no effect, isolate the exact hop before taking any recovery action:

1. **Hop 1 — Producer Outbox (`app.outbox_publication` + `app.river_job` queue `publish`):**
   - Check `jobs_attempts_total{job_queue="publish", job_kind="publish_event_v1"}` and LogsQL:

     ```text
     content:"river attempt" AND queue:"publish" AND (outcome:in("failed", "cancelled", "panic") OR exhausted:true)
     ```

   - Run [sql/outbox_backlog.sql](sql/outbox_backlog.sql) on the producer database.

   - If a row appears in `discarded` or `cancelled` state (for example after `publication_unavailable` or `publication_unconfirmed`), do **not** manually reset `app.river_job.state`. Run the producer's `outbox/repair` command (`orders-repair` or `invitations-repair`) with `action: "inspect"` to scan the retained JetStream stream before deciding between `retry` (only when `history_complete = true` and `accepted_seq = 0`) and `dispose` (when already published or explicitly closed).

   - If `outbox_backlog.sql` returns zero rows, verify the completed job's `metadata -> 'publication'` (`stream`, `sequence`) or producer event ID and move to Hop 2.
2. **Hop 2 — JetStream stream and durable consumer:**
   - Check the infrastructure NATS/JetStream exporter or `nats stream info` / `nats consumer info` for stream retention (`first_seq`, `last_seq`), `num_pending`, `num_ack_pending`, `num_redelivered`, and `JS_ADVISORIES`.
   - **Critical caveat:** `num_pending = 0` and an advanced `AckFloor` do **not** prove the consumer applied every event. A handler killed on `MaxDeliver` with a lost advisory leaves zero pending messages in JetStream while the Limits stream still retains the original message.
3. **Hop 3 — Consumer Inbox (`app.inbox`, `app.inbox_quarantine`, `app.inbox_subscription`, `app.inbox_reconcile_gaps`):**
   - Search consumer stdout logs in VictoriaLogs:

     ```text
     content:in("inbox_quarantined", "inbox_uncertain", "inbox_ack_uncertain", "inbox_retry", "inbox_redelivery")
     ```

   - Run [sql/inbox_diagnostics.sql](sql/inbox_diagnostics.sql) on the consumer database (never selects `original_headers` or `original_payload`).

   - **If the event is in `app.inbox_quarantine`:** inspect with `inbox-redrive` (`audit-redrive` or `inventory/events/cmd/inbox-redrive`, `Action: inspect`), fix the root cause (or reconcile an active `redrive_requested`/`outcome_unknown` attempt with `Action: reconcile`), then run `Action: redrive` under the **exact** stored `logical_consumer` or record `Action: discard` with `Dependents`. Never republish to the public stream (broker deduplication can suppress it or wake unrelated subscribers).

   - **If the event is absent from both `app.inbox` and `app.inbox_quarantine`:** run `inbox-reconcile` (`audit-reconcile` or `inventory/events/cmd/inbox-reconcile`) against the retained stream. It captures missing deliveries past the processing window into `app.inbox_quarantine` (`failure_code = 'missed_delivery'`) without mutating business state, and records any expired unverified range in `app.inbox_reconcile_gaps`. Then recover the captured case through `inbox-redrive`.

See [messaging recovery](../architecture/messaging/recovery.md) and [inbox reconciliation](../../internal/platform/inbox/reconcile/README.md) for generation changes and divergent-restore fencing.

## Saga: uncertain payment and held reservation

**Keep the reservation held until Inventory applies a verified payment decision.** A timeout, an empty backlog or a provider lookup that found nothing cannot establish the outcome.

### Check the exact reservation

Use the diagnostic login on each primary separately. Start with [held reservations](sql/inventory_saga.sql) (`decision_outcome IS NULL`) or [open payments](sql/payments_saga.sql) (`status NOT IN ('succeeded', 'declined')`). Bind the same tenant, reservation and order UUIDs for both lookups. Each view retains settled rows.

```sql
-- Payments
SELECT * FROM diagnostics.payments_saga
WHERE tenant_id = $1 AND reservation_id = $2 AND order_id = $3;

-- Inventory
SELECT * FROM diagnostics.inventory_saga
WHERE tenant_id = $1 AND reservation_id = $2 AND order_id = $3;
```

A missing payment can mean the buyer reserved stock before starting payment. Verify the original request and identifiers with the owner. If either record is missing, a legacy payment lacks an order, or evidence conflicts, leave the outcome unknown. Never reuse a reservation for a different payment.

### Choose the next payment action

Run [`payment-recover`](../../examples/payments/README.md) with `action: inspect` under the recovery role. Use that snapshot for `had_uncertain`, stored charge details, job details and all `expected_*` approval fields. A job can exist before the worker records its ID on the payment. Wait for a running job to finish or for River to rescue it. The [recovery command](../../examples/payments/recover/recover.go) checks the current state and budget again.

| Payment state | What can happen next |
| --- | --- |
| `pending` or `retryable`, no uncertainty | The [worker](../../examples/payments/worker/worker.go) can POST a charge before `pay_by`. After a definitive 429 exhausts the job, fix the rate limit and approve `retry_pre_dispatch` if eligible. For an expired retryable payment with a prior dispatch and no charge ID, this records a pre-send decline without another POST. A documented local `confirm_declined` requires zero dispatches, no charge ID and no uncertainty. |
| `processing` with a known charge | A direct response can have `had_uncertain = false`. The worker checks that charge by GET. Keep holding stock. |
| `dispatching`, `reconciling` or `uncertain` | Allow the attempt to settle. Automatic recovery looks up the charge. With no known ID, a confirmed negative lookup after the provider's visibility delay can allow a guarded POST under the same scope, request hash, idempotency window, deadline and dispatch limits. |
| `needs_reconciliation` or a stopped job after possible dispatch | For an eligible job, `requeue_inquiry` allows one read-only inquiry. For `confirm_succeeded` or `confirm_declined`, use `require_provider_check: true` and the read-only `OperatorProvider` key. Inconclusive evidence leaves the payment open. |

### Trace the terminal fact through Inventory

1. **Payments fact.** Require `status = fact_outcome` (`succeeded` or `declined`) and matching, present `outcome_event_id` and `fact_event_id`. If the fact or Outbox binding is missing, escalate to Payments. Never repeat the charge to repair delivery.

2. **Publication.** A retained `completed` Outbox job with `outbox_stream = 'PAYMENTS'` and positive `outbox_sequence` records broker acceptance. For incomplete work check [`diagnostics.outbox_payments`](sql/outbox_payments.sql), relay health and retained stream history. A pruned job leaves publication unverified in SQL. Check the original event before considering any replay.

3. **Inbox.** On Inventory, bind the exact `fact_event_id` and check [the receipt](sql/inbox_diagnostics.sql) independently of the reservation decision.

   ```sql
   SELECT * FROM diagnostics.inbox_receipts
   WHERE logical_consumer = 'inventory.payment_outcome' AND event_id = $1;
   ```

4. **Missing receipt with a held reservation.** Check the subscriber, stream generation, quarantine and reconciliation gaps. For a confirmed publication past the processing window, run Inventory's `inbox-reconcile` against retained history. Match the event ID, consumer, generation and stream sequence before using `inbox-redrive` to inspect and redrive the captured case. Escalate gaps and conflicting evidence to the owners.

5. **Application.** Read both Inventory views again. Require the exact receipt and `decision_event_id = fact_event_id`. Success requires `confirmed` with `payment_settled`. Decline requires `released` with `payment_declined` or, for pre-send rejection or a documented local decline, `cancelled_before_payment`. Check [Inventory](../../examples/inventory/README.md) if the receipt and decision disagree.

[Integration checks](../../examples/inventory/integration/saga_signals_test.go) exercise the diagnostic roles, lost provider replies and missed compensation.

## Least-privilege read-only SQL access

Install only the selected views in each service database. PostgreSQL checks the view owner's access to the underlying relations. The diagnostic login receives no membership, no access to the `app` or `migrations` schemas and no grants on underlying tables. Direct grants can expose private fields and invalidate the migration checks. Keep the existing application and worker roles unchanged.

For example, after deploying Invitations with local mail, run this once as the database administrator in the **invitations** database. Start psql in the repository root. Supply authentication to the new login through the environment's secret management. The schema is reserved for these reviewed views.

```sql
\set ON_ERROR_STOP on
BEGIN;
CREATE ROLE invitations_diag_ro LOGIN;
GRANT CONNECT ON DATABASE invitations TO invitations_diag_ro;
CREATE SCHEMA diagnostics;
GRANT USAGE ON SCHEMA diagnostics TO invitations_diag_ro;
GRANT USAGE, CREATE ON SCHEMA diagnostics TO invitations_migrator;
SET LOCAL ROLE invitations_migrator;
SET LOCAL search_path = pg_catalog;
\i docs/operations/sql/request_receipt_by_op_ref.sql
\i docs/operations/sql/river_backlog.sql
\i docs/operations/sql/mail_backlog.sql
GRANT SELECT ON ALL TABLES IN SCHEMA diagnostics TO invitations_diag_ro;
RESET ROLE;
REVOKE USAGE, CREATE ON SCHEMA diagnostics FROM invitations_migrator;
COMMIT;
```

The views expose data across the service. They are for authorized operators only. Grant access by view name if responsibilities differ. Use a fresh restricted connection for the investigation. For example, replace the sample reference with the one from the service.

```sql
BEGIN READ ONLY;
SET LOCAL app.op_ref = '0123456789abcdef';
SELECT * FROM diagnostics.request_receipt_by_op_ref;
SELECT * FROM diagnostics.mail_backlog;
COMMIT;
```

For another database, use its migrator and diagnostic login. Load only definitions for installed tables, with one publisher definition per database. Keep schema ownership with the database administrator. The migrator owns the views and needs schema creation rights only inside the installation transaction. Permanent ownership or creation rights outside `app` and `migrations` cause `postgres_target` on its next connection.

To update compatible views, repeat the temporary grant, role switch, definitions, grants on approved views, role reset and revocation in one transaction. Before changing a table in a way that breaks a view, coordinate removal and replacement of the view with the migration. Preserve mail, jobs and receipts. Check a fresh reader connection, verify that direct table access fails, and repeat migration verification before resuming service.
