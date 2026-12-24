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
| **Unknown write outcome** | `http_server_requests_total{error_type="outcome_unknown"}` and `idempotency_outcomes_total{op_outcome="unknown"}` | `idempotency_outcomes_total{rpc_method!="", op_outcome="unknown"}` | `rpc_client_calls_total{rpc_outcome=~"timeout\|unavailable"}` on a write without `write-outcome: uncommitted` | Search LogsQL by `op_ref:<16-hex>` across replicas. If logs are absent, [look up the receipt through the diagnostic view](#least-privilege-read-only-sql-access) on the primary. Only retry the exact original request under the same `Idempotency-Key`. |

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

### Find the job and its delivery

Start with `BackendRiverJobExhausted`, `BackendRiverJobPanic` and the River row of the [dashboard](observability/grafana-application-diagnostics.json). Look up the worker's bounded `reason`, `job_id`, `attempt` and `overdue_ms` in VictoriaLogs.

```text
content:"river attempt" AND queue:"mail" AND (outcome:in("failed", "cancelled", "panic") OR exhausted:true)
```

`jobs_attempts_total` counts finished attempts. A stopped worker can leave no errors. An expired notice can count as a successful job even when the recipient never received mail.

On the primary, use the [River](sql/river_backlog.sql) and [mail](sql/mail_backlog.sql) views with the diagnostic login. Set the optional comma-separated source kinds to the product's mandatory notices to include cancellations due to expiry.

```sql
BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;
SELECT * FROM diagnostics.river_leader;
SELECT * FROM diagnostics.river_backlog;
SET LOCAL app.mandatory_mail_source_kinds = 'appointment_cancellation';
SELECT * FROM diagnostics.mail_backlog;
COMMIT;
```

Check the leader lease, the oldest due job and the longest running attempt. A valid lease alone says nothing about a particular queue's consumers. Match `mail_backlog.matched_job_id` to `diagnostics.river_jobs.job_id` for current non-completed jobs. A retained `discarded` job can outlive a resolved delivery. An absent job can be a pruned completion. Confirm the delivery outcome separately.

### Decide what can happen next

Run `mail-recover -f <recover.yaml>` with `action: "inspect"` for the exact `delivery_id`. Check the sanitized `last_error_code` and compare the reported River job with the backlog. Keep the report private. Local preparation can report eligibility, and transport configuration enables replay checks. The event-driven Mail service checks its remote source when acting. Treat missing checks as unknown.

| Delivery and job evidence | Safe next action |
| --- | --- |
| Any job still `running` | Allow the worker to finish or River to rescue the claim. Wait for the dispatch settle interval and inspect again before intervening. |
| `pending` or `retryable`, `had_uncertain=false`, job `discarded` | Fix the confirmed cause, such as `mail_rate_limited` after 429. If eligible before `send_by`, approve a bounded `retry` of that job. After expiry, consider `dispose` or an authorized `reissue`. |
| `failed_permanent` after a rejection or template error | Correct the input or ship a new template version. Inspect eligibility and prior decisions before authorizing a `reissue` with a new deadline. Follow the replacement through acceptance. If the owner no longer requires the message, record the reason and evidence for `dispose`. |
| `dispatching` (even with null `uncertain_since`) or `uncertain` | The provider may have accepted the send. Check the original deduplication scope and delivery tag. For confirmed acceptance use `confirm_accepted` with `require_provider_check: true` and the separate read-only `OperatorMail` key. Otherwise consider `retry_idempotent` only for a retryable job within both windows with matching scope, request hash, eligibility and remaining budget. Never approve plain `retry`. |
| `needs_reconciliation`, expired replay window or changed scope or hash | Stop retries and reconcile provider evidence. Confirm verified acceptance, record a disposition with the dependent outcome, or require the owner's explicit duplicate-risk acknowledgement for an uncertain reissue. |
| Mandatory `cancelled` notice with `cancel_reason='expired'` | Verify the current need, recipient and absence of a prior disposition or replacement. If authorized, `reissue` with a future `reissue_send_by`. Track the new `replacement_delivery_id` to provider acceptance. |
| `accepted` or already disposed or replaced | Leave the old job alone. Check any replacement separately. Zero backlog rows alone cannot establish acceptance. |

Use a private approval file (`0400` or `0600`) with a fresh `decision_id` per decision. Match the observed `status`, `attempt_count`, `job_state` and `job_attempt` in the corresponding `expected_*` fields. On `mail_recovery_outcome_unknown`, inspect or replay the exact same decision. See the [mail recovery matrix](../../internal/platform/mail/recover/README.md) and [mail scenarios](../../examples/invitations/integration/mail_signals_test.go).

## Outbox and Inbox: locate where event delivery broke

### Check the producer

Start with `jobs_attempts_total{job_queue="publish", job_kind="publish_event_v1"}` and the `river attempt` logs for `queue:"publish"`. Use the view for the producer database. Filter by the event or publication job when known.

| Producer | Query | Recovery for a discarded or cancelled job |
| --- | --- | --- |
| [Orders](sql/outbox_orders.sql) | `SELECT * FROM diagnostics.outbox_orders` | [orders-repair](../../examples/messaging/orders/cmd/orders-repair/main.go) reads the binding in `draft_request`. Its report gives `first`, `last` and `accepted_sequence`. A zero sequence leaves possible acceptance outside retained history. Verify history, generation and downstream outcomes independently before considering a retry. |
| [Invitations Events](sql/outbox_invitations.sql) | `SELECT * FROM diagnostics.outbox_invitations` | [publication-repair](../../examples/invitations/events/README.md) checks `outbox_publication` and decision history. Consider a retry only when `inspect` reports `eligible_for_retry=true`. Escalate incomplete history. |
| [Payments Events](sql/outbox_payments.sql) | `SELECT * FROM diagnostics.outbox_payments` | This producer has no publication repair journal or matching repair command. Follow the [Saga checks](#saga-uncertain-payment-and-held-reservation) and escalate unresolved publication to the Payments owner. |

Orders and Invitations use `-f <repair.yaml>` with a private approval for `action: "inspect"` matching `job_id`, `event_id`, `state` and `attempt`. Even inspection records a decision. Use the recovery credentials separately from the diagnostic login. For confirmed acceptance, reconcile consumers and record the approved `dispose`. For an approved `retry` or `dispose`, supply a fresh approval ID and the dependent outcome. Never reset River state manually.

The [Orders](../../examples/messaging/orders/integration/repair/repair_test.go) and [Invitations](../../examples/invitations/integration/publication_repair_test.go) views exclude disposed jobs even when River retains the terminal row. All three views cover retained jobs only. Empty results cannot distinguish a confirmed publication from an absent obligation or pruned history. Obtain the exact event ID and positive publication evidence from the owner, retained broker message or archive. Escalate unknown outcomes before retrying.

### Check the stream and consumer

Use the JetStream exporter or `nats stream info` and `nats consumer info` for stream bounds, retention, deliveries and pending acknowledgments. Check the source generation and `JS_ADVISORIES`. After a lost final delivery and missing advisory, pending counts and the ACK floor can look healthy.

Search VictoriaLogs for `inbox_quarantined`, `inbox_uncertain`, `inbox_ack_uncertain`, `inbox_retry` or `inbox_redelivery`. On the consumer primary, use the [Inbox views](sql/inbox_diagnostics.sql).

1. Query `diagnostics.inbox_receipts` by `logical_consumer` and `event_id`. Verify the local effect or continuation. An Inbox receipt for a queued email proves the handoff. Check the mail delivery separately.
2. Check `diagnostics.inbox_quarantine` for open cases and active decisions. For malformed events use the consumer, stream, generation and sequence. Inspect with `audit-redrive` or the service's `inbox-redrive`. Reconcile an active attempt with `Action: reconcile`. After fixing the cause, authorize bounded `redrive` for the stored consumer, or `discard` with the affected dependents. Never republish publicly.
3. When evidence is missing, check `diagnostics.inbox_subscription` for the matching generation, coverage, pending count and deadline. Run `audit-reconcile` or the service's `inbox-reconcile` with the registered identity. The scan captures retained unresolved messages past the processing window with `failure_code='missing'`. It leaves business state unchanged. A late commit remains possible. Inspect again before redrive.
4. Escalate open ranges from `diagnostics.inbox_reconcile_gaps` to the owner. Preserve unverified ranges and fence divergent restores. See [messaging recovery](../architecture/messaging/recovery.md) and [Inbox reconciliation](../../internal/platform/inbox/reconcile/README.md).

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
