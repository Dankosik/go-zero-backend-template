# Application diagnostics and safe recovery

[Operations overview](README.md) · [Observability decision](../decisions/006-observability.md) · [Release handoff](release.md) · [Independent restore](restore.md)

**Safety invariants:**

1. **Absent metrics never prove absent work.** Stopped workers, missing River leaders, crash-stranded `dispatching` rows, expired mandatory notices whose River job completed, and missed final JetStream deliveries emit zero failure increments — verify read-only PostgreSQL views before declaring queues healthy.
2. **Aggregate alerts never authorize mutations.** Alerts narrow where to look; never retry mail, re-charge payment, or release stock from an alert alone.
3. **Restrict correlation data.** Keep raw keys, addresses, payloads, tokens, and unfiltered errors out of reports; never place entity IDs in metric labels or alert annotations. Diagnostic views expose lookup IDs only for authorized support.

## Portable artifacts and ownership boundary

Copy artifacts for adopted capabilities and [install SQL views](#least-privilege-read-only-sql-access) under the schema owner. Environment owners operate ingestion, retention, routing, and RBAC; services start even without monitoring.

| Artifact | Purpose | Product owns | Environment owner |
| --- | --- | --- | --- |
| [`grafana-application-diagnostics.json`](observability/grafana-application-diagnostics.json) | Grafana 13.x dashboard (`${datasource}`, `$job`) | Copy as-is; keep metric/label names aligned with `internal/platform` | Grafana, Prometheus datasource, folder/RBAC, VictoriaLogs/Tempo links |
| [`prometheus-rules.yaml`](observability/prometheus-rules.yaml) | Alert rules for emitted OTLP metrics | Tune thresholds/ratios/`for:` marked `tuning_required: product` | Prometheus 3.x OTLP or Collector remote write, Alertmanager routing/silences |
| [`prometheus-rules-test.yaml`](observability/prometheus-rules-test.yaml) | `promtool test rules` (fire, zero false alerts, resolve) | Update with product-tuned thresholds | CI/deploy rule validation |
| [`sql/request_receipt_by_op_ref.sql`](sql/request_receipt_by_op_ref.sql) | Receipt lookup by 16-hex `op_ref` | Align with `app.request_receipt` | Least-privilege RO session |
| [`sql/river_backlog.sql`](sql/river_backlog.sql) | Leader lease + non-completed jobs (no `args`) | Any River worker service | Scheduled/on-call RO check |
| [`sql/mail_backlog.sql`](sql/mail_backlog.sql) | Open deliveries, stranded `dispatching` (`uncertain_since IS NULL` included), mandatory expired notices | Set `app.mandatory_mail_source_kinds` (e.g. `appointment_cancellation`) | RO role + `mail-recover` custody |
| [`outbox_orders.sql`](sql/outbox_orders.sql), [`outbox_invitations.sql`](sql/outbox_invitations.sql), [`outbox_payments.sql`](sql/outbox_payments.sql) | Retained Outbox work per publisher | Select matching publisher schema & repair tool | RO view access + authorized JetStream recovery |
| [`sql/inbox_diagnostics.sql`](sql/inbox_diagnostics.sql) | Reconciliation coverage, gaps, quarantine, active redrives (no raw payloads) | Pair with `inbox-reconcile` / `inbox-redrive` | Scheduled `inbox-reconcile` + RO role |
| [`sql/payments_saga.sql`](sql/payments_saga.sql), [`sql/inventory_saga.sql`](sql/inventory_saga.sql) | Cross-DB open payments & held stock | Correlate `(tenant_id, reservation_id, order_id, payment_id, outcome_event_id)` | Separate RO roles per DB |

## Signal authority and OTLP translation

Narrow failures with the lightest layer; prove state in the authoritative layer before mutating:

| Question | Prometheus | LogsQL (stdout) & Tempo | PostgreSQL RO & provider |
| --- | --- | --- | --- |
| Overload, access denial, or dependency failure? | Primary (HTTP/RPC/access/degraded) | `code`, `access_reason`, `bearer/browser authentication` `outcome`, `rpc client` `peer`, spans | Only after `outcome_unknown` |
| PG pool wait vs SQL error? | Primary (pool gauges/waits, op/commit counters) | `phase`, `outcome`, `cause`, pool stats, `op_ref` | `app.request_receipt` for `outcome_unknown`; DBA for server blockers |
| River exhaustion or panic? | Finished attempts (`jobs_*`) | `river attempt` (`reason`, `job_id`, `attempt`/`max_attempts`, `overdue_ms`, `op_ref`), span `river.attempt` | Stuck `running` jobs, missing leader, unattempted backlog |
| Mail/payment uncertainty, stranded `dispatching`, held stock? | Cannot prove (crashes & expired notices emit zero errors) | `op_ref`, `reason` (`mail_unconfirmed`, `payment_unconfirmed`) | **Authoritative:** `mail_backlog.sql`, `payments_saga.sql`, `inventory_saga.sql`, `mail-recover inspect`, `payment-recover inspect`, RO provider check |
| Outbox → JetStream → Inbox break? | Publish attempts + broker exporter | `river attempt`, `outbox.publish`, `inbox.receive`, `inbox_*` | Publisher view, retained stream/generation, subscriber coverage, quarantine, local decision |

### Verify the dashboard and alerts

Load [`prometheus-rules.yaml`](observability/prometheus-rules.yaml) into the Prometheus queried by Grafana (first observations start at `1`, so rate/increase graphs can stay `0` while an alert fires; check alert state and telemetry absence separately). With `promtool` 3.5.5 on `PATH` and Docker (`promtest` enables live verification, omitted from default integration):

```sh
promtool check rules docs/operations/observability/prometheus-rules.yaml
promtool test rules docs/operations/observability/prometheus-rules-test.yaml
go test -race -count=1 -tags=integration,promtest -run '^TestPrometheusLiveDashboardAndRules$' ./tests/contract
```

Verify Alertmanager routing to on-call channels in the target environment.

### Exact OTLP to Prometheus metric map

[`telemetry.Start`](../../internal/platform/telemetry/telemetry.go) attaches `service.name` (→ `job`) and opaque 32-hex `service.instance.id` (→ `instance`, preventing replica collisions) under Prometheus 3.x `otlp.translation_strategy: UnderscoreEscapingWithSuffixes` and Collector `prometheusremotewrite`:

* Instruments embed `_total`/`_seconds` and omit OTel `unit` (exact names, no duplicate suffixes).
* Dotted OTel keys become underscores (`http.route` → `http_route`, `db.phase` → `db_phase`, `job.exhausted` → `job_exhausted`; quote dotted labels under `NoUTF8EscapingWithSuffixes`).
* OTel Go counters start at `1`, so stock Prometheus 3.x `increase(m[5m])` evaluates to `0` on single `[1, 1]` events; [`prometheus-rules.yaml`](observability/prometheus-rules.yaml) pairs `increase(m[5m]) > 0` with `(m unless max_over_time(m[1h] offset 5m)) > 0` for immediate firing, 5m resolution, and resilience to brief collector gaps.

| OTel / Prometheus metric | Type (unit) | Labels (+ `job`, `instance`) | Package |
| --- | --- | --- | --- |
| `http_server_requests_total` | Counter (requests) | `http_request_method`, `http_route`, `http_response_status_code`, optional `error_type` | [web](../../internal/platform/web/metrics.go) |
| `http_server_duration_seconds` (`_bucket`, `_sum`, `_count`) | Histogram (seconds) | `http_request_method`, `http_route`, `http_response_status_code` | [web](../../internal/platform/web/metrics.go) |
| `access_decisions_total` | Counter (decisions) | `caller_kind`, `access_reason` | [web](../../internal/platform/web/metrics.go) |
| `idempotency_outcomes_total` | Counter (outcomes) | `op_outcome`, + `http_route` (HTTP) or `rpc_service`, `rpc_method` (RPC) | [web](../../internal/platform/web/metrics.go), [peer](../../internal/platform/peer/trace.go) |
| `http_degraded_responses_total` | Counter (responses) | `http_route`, `degraded` | [web](../../internal/platform/web/metrics.go) |
| `rpc_server_calls_total` | Counter (calls) | `rpc_service`, `rpc_method`, `rpc_grpc_status_code`, optional `access_reason` | [peer](../../internal/platform/peer/trace.go) |
| `rpc_server_duration_seconds` (`_bucket`, `_sum`, `_count`) | Histogram (seconds) | `rpc_service`, `rpc_method`, `rpc_grpc_status_code` | [peer](../../internal/platform/peer/trace.go) |
| `rpc_client_calls_total` | Counter (calls) | `rpc_peer`, `rpc_service`, `rpc_method`, `rpc_grpc_status_code`, `rpc_outcome` | [rpcclient](../../internal/platform/peer/rpcclient/trace.go) |
| `rpc_client_duration_seconds` (`_bucket`, `_sum`, `_count`) | Histogram (seconds) | `rpc_peer`, `rpc_service`, `rpc_method`, `rpc_outcome` | [rpcclient](../../internal/platform/peer/rpcclient/trace.go) |
| `db_operations_total` | Counter (operations) | `db_phase`, `db_outcome`, `db_cause` | [postgres](../../internal/platform/postgres/diagnostics.go) |
| `db_operation_duration_seconds` (`_bucket`, `_sum`, `_count`) | Histogram (seconds) | `db_phase`, `db_outcome`, `db_cause` | [postgres](../../internal/platform/postgres/diagnostics.go) |
| `db_commit_outcomes_total` | Counter (commits) | `db_outcome` | [postgres](../../internal/platform/postgres/diagnostics.go) |
| `db_pool_connections` | Gauge (connections) | `db_pool_role` (`app`/`worker`), `state` (`acquired`, `idle`, `constructing`, `max`) | [postgres](../../internal/platform/postgres/diagnostics.go) |
| `db_pool_acquire_canceled_total` | Counter (cancels) | `db_pool_role` | [postgres](../../internal/platform/postgres/diagnostics.go) |
| `db_pool_empty_wait_seconds_total` | Counter (seconds) | `db_pool_role` | [postgres](../../internal/platform/postgres/diagnostics.go) |
| `jobs_attempts_total` | Counter (attempts) | `job_queue`, `job_kind`, `job_outcome`, `job_exhausted` | [jobs](../../internal/platform/jobs/client.go) |
| `jobs_attempt_duration_seconds` (`_bucket`, `_sum`, `_count`) | Histogram (seconds) | `job_queue`, `job_kind`, `job_outcome` | [jobs](../../internal/platform/jobs/client.go) |

### Known telemetry gaps

Proposed in [messaging operations](../architecture/messaging/operations.md#minimum-signals-and-data-protection) or [operations](README.md#signals-and-dashboards) but **not** emitted as OTel metrics today:

| Surface | Missing from OTLP | Use instead |
| --- | --- | --- |
| Inbox consumer | `messaging_inbox_*` | LogsQL `inbox_*` (`inbox_quarantined`, `inbox_uncertain`, `inbox_ack_uncertain`, `inbox_retry`, `inbox_duplicate`), `inbox.receive` spans, worker `db_pool_*`, [`sql/inbox_diagnostics.sql`](sql/inbox_diagnostics.sql) |
| Queue age, leader, reconciliation | `messaging_publish_oldest_unresolved_seconds`, `messaging_job_overdue_seconds`, `messaging_quarantine_open`, `messaging_reconciliation_*` | Installed River, mail, publisher, and Inbox views + log `overdue_ms` |
| Bearer `401` | [`bearer.go`](../../internal/platform/identity/bearer/bearer.go) skips `web.ObserveAccess` | `http_server_requests_total{http_response_status_code="401", error_type="unauthorized"}` + LogsQL `content:"bearer authentication"` (`missing`, `ambiguous`, `invalid`, `expired`) |
| Valkey/Redis cache | OTel counters in [`redis/display`](../../internal/platform/redis/display/cache.go) | LogsQL `<operation>` `outcome` (`cache_hit`, `cache_miss`, `cache_bypass`, `cache_stale`, `cache_failed`, `cache_set_failed`), Valkey exporter, origin panels |
| Go runtime & build metadata | `go_goroutines`, `go_memstats_*`, `service.version` | Container/host metrics + image digest labels at Collector |
| PG & JetStream internals | Out of app OTLP scope | `postgres_exporter`, NATS/JetStream exporter |

## HTTP and RPC: access refusal vs overload vs dependency failure

Check HTTP/RPC rows in [`grafana-application-diagnostics.json`](observability/grafana-application-diagnostics.json), then pivot to VictoriaLogs/Tempo by `trace` and `op_ref`.

| Class | HTTP PromQL | RPC server PromQL | RPC client PromQL | Logs & safe action |
| --- | --- | --- | --- | --- |
| **Access refusal** | `http_server_requests_total{http_response_status_code=~"401\|403"}`, `access_decisions_total{access_reason=~"missing_caller\|caller_kind_denied\|peer_denied\|delegation_denied\|action_denied\|resource_denied\|replay_denied"}` | `rpc_server_calls_total{rpc_grpc_status_code=~"PermissionDenied\|Unauthenticated"}` or `access_reason=~".*_denied\|missing_caller"` | `rpc_client_calls_total{rpc_outcome="denied"}` | LogsQL `content:"bearer authentication"`, `content:"browser authentication"`, `access_reason:*`. Fix token, scope, membership, or revocation; never restart/loosen auth. |
| **Overload / drain** | `http_server_requests_total{http_route!="/readyz", http_response_status_code="503", error_type="unavailable"}` | `rpc_server_calls_total{rpc_grpc_status_code="ResourceExhausted"}` (trailer `write-outcome: uncommitted`; drain returns `Unavailable` + same trailer) | `rpc_client_calls_total{rpc_outcome="overloaded"}` | Check `/readyz` and stderr (`phase=stopping` = drain); else correlate `db_pool_connections` and `http_server_duration_seconds`. |
| **Dependency / auth source** | `http_server_requests_total{http_route!="/readyz", error_type=~"dependency_unavailable\|timeout\|invalid_reply"}`, `access_decisions_total{access_reason=~"source_unavailable\|source_timeout"}`, `http_degraded_responses_total` | `rpc_server_calls_total{rpc_grpc_status_code=~"Unavailable\|DeadlineExceeded", access_reason=~"\|allowed\|source_unavailable\|source_timeout"}` | `rpc_client_calls_total{rpc_outcome=~"unavailable\|timeout\|budget_exhausted\|failed"}` | `rpc_outcome="budget_exhausted"` = caller out of deadline reserve pre-dial (check upstream latency first). `source_unavailable` = check JWKS or membership DB. |
| **Unknown write** | `http_server_requests_total{error_type="outcome_unknown"}`, `idempotency_outcomes_total{op_outcome="unknown"}` | `idempotency_outcomes_total{rpc_method!="", op_outcome="unknown"}` | `rpc_client_calls_total{rpc_outcome=~"timeout\|unavailable"}` on write without `write-outcome: uncommitted` | Search LogsQL `op_ref:<16-hex>` across replicas or [query receipt view](#least-privilege-read-only-sql-access) on primary; retry only exact request + `Idempotency-Key`. |

VictoriaLogs queries (sanitized stdout):

```text
content:"http request" AND (code:"dependency_unavailable" OR code:"unavailable" OR code:"outcome_unknown")
content:"http request" AND op_ref:"0123456789abcdef"
content:"rpc client" AND outcome:in("unavailable", "timeout", "overloaded", "budget_exhausted", "denied")
```

**Quotes exception:** [Quotes](../../examples/rpc/quotes/internal/handler/quotehandler.go) (anonymous loopback) maps upstream errors to plain `503 unavailable`; protected services (`invitations`, `booking`, `payments`, `inventory`, `orders`, `browser-confirm`, `delegation`, `calculations`) emit `dependency_unavailable` to separate overload (`unavailable`) from dependency failure.

## PostgreSQL: pool wait vs operation error

Never treat pool waits as SQL errors or raise `MaxConns` above cluster budget without inspecting active leases.

1. **Pool wait saturation:**
   * `db_pool_connections{db_pool_role=~"app|worker"}` per `(job, instance)`: `acquired == max` = queries hold all slots; `constructing > 0` with `idle == 0` = slow TCP/TLS/SCRAM or `AfterConnect` blocking creation.
   * `rate(db_pool_empty_wait_seconds_total[5m])`, `rate(db_pool_acquire_canceled_total[5m])`, `db_operations_total{db_phase="acquire", db_outcome="unavailable", db_cause="deadline"}` (`postgres.ErrAcquireTimeout`).
   * Compare `db_operation_duration_seconds_bucket{db_phase="acquire"}` vs `write`/`commit`.
2. **Operation errors** (group by `(db_phase, db_outcome, db_cause)`; exclude expected `not_found`):
   * `db_cause="57014"` (`QueryCanceled`) / `deadline` on `write`/`lookup`: `SET LOCAL statement_timeout` or request deadline exceeded.
   * `db_cause="55P03"` (`LockNotAvailable`): `SET LOCAL lock_timeout` exceeded.
   * `db_cause=~"40001|40P01"`: serialization/deadlock (`ErrCommitAborted`, confirmed rollback).
   * `db_cause="42501"` / `target`: revoked grant, non-primary, or wrong role (`postgres.ErrTarget`).
   * `db_cause=~"connection|trust"`: network drop, closed backend, or TLS mismatch.
   * `db_commit_outcomes_total{db_outcome="outcome_unknown"}`: connection lost/timed out after `COMMIT` dispatch.
3. **Verify `outcome_unknown`:** Search `content:"postgres" AND op_ref:"<16-hex>"` or query `diagnostics.request_receipt_by_op_ref` ([below](#least-privilege-read-only-sql-access)), confirm identity with the service, recover via authorized retry under original key, and verify delivery/publication separately.

## River and mail: stalled work, exhausted attempts and uncertain delivery

### Find the job and its delivery

Start with `BackendRiverJobExhausted`, `BackendRiverJobPanic`, and the River dashboard row; inspect `reason`, `job_id`, `attempt`, `overdue_ms` in VictoriaLogs:

```text
content:"river attempt" AND queue:"mail" AND (outcome:in("failed", "cancelled", "panic") OR exhausted:true)
```

`jobs_attempts_total` counts only finished attempts (stopped workers emit zero errors; expired notices complete as successful jobs). Query [`river_backlog.sql`](sql/river_backlog.sql) and [`mail_backlog.sql`](sql/mail_backlog.sql) on primary (set `app.mandatory_mail_source_kinds` to surface mandatory expiry cancellations):

```sql
BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;
SELECT * FROM diagnostics.river_leader;
SELECT * FROM diagnostics.river_backlog;
SET LOCAL app.mandatory_mail_source_kinds = 'appointment_cancellation';
SELECT * FROM diagnostics.mail_backlog;
COMMIT;
```

Check leader lease (valid lease never proves a specific queue has consumers), oldest due job, and longest running attempt. Match `mail_backlog.matched_job_id` → `diagnostics.river_jobs.job_id` for active jobs — retained `discarded` jobs outlive resolved deliveries and absent jobs may be pruned completions, so verify delivery status separately.

### Decide what can happen next

Run `mail-recover -f <recover.yaml>` (`action: "inspect"`, exact `delivery_id`; keep report private — checks sanitized `last_error_code`, local `Prepare` eligibility, transport replay state, and remote source for event-driven Mail; missing checks = unknown).

Apply the canonical [mail recovery decision matrix](../../internal/platform/mail/recover/README.md#decision-matrix) for all transitions (`running`, `pending`/`retryable`, `failed_permanent`, `dispatching`/`uncertain`, `needs_reconciliation`, `accepted`). Diagnostic hooks:

* **Mandatory expired notices** (`cancelled`, `cancel_reason='expired'` via `app.mandatory_mail_source_kinds`): confirm current need, recipient, and no prior disposition/replacement before authorizing `reissue` with future `reissue_send_by`, then track `replacement_delivery_id` to acceptance. Zero backlog rows alone never prove acceptance.
* **Approval & replay:** Private approval file (`0400`/`0600`), fresh `decision_id`, exact `expected_*` (`status`, `attempt_count`, `job_state`, `job_attempt`). On `mail_recovery_outcome_unknown`, inspect or replay the exact same decision ([`mail_signals_test.go`](../../examples/invitations/integration/mail_signals_test.go)).

## Outbox and Inbox: locate where event delivery broke

### Check the producer

Check `jobs_attempts_total{job_queue="publish", job_kind="publish_event_v1"}`, `river attempt` logs (`queue:"publish"`), and the matching publisher view:

| Producer | View | Recovery for discarded/cancelled job |
| --- | --- | --- |
| [Orders](sql/outbox_orders.sql) | `diagnostics.outbox_orders` | [`orders-repair`](../../examples/messaging/orders/cmd/orders-repair/main.go) reads `draft_request`, reports `first`/`last`/`accepted_sequence` (`0` leaves acceptance possible outside retained history — verify history, generation, downstream effects before retrying). |
| [Invitations Events](sql/outbox_invitations.sql) | `diagnostics.outbox_invitations` | [`publication-repair`](../../examples/invitations/events/README.md) checks `outbox_publication` + decision history; retry only if `eligible_for_retry=true`; escalate incomplete history. |
| [Payments Events](sql/outbox_payments.sql) | `diagnostics.outbox_payments` | No repair journal/command — follow [Saga checks](#saga-uncertain-payment-and-held-reservation) and escalate to Payments owner. |

Orders/Invitations use `-f <repair.yaml>` + private approval (`action: "inspect"` matching `job_id`, `event_id`, `state`, `attempt` — even inspection records a decision; use recovery credentials separately from diagnostic login). Supply fresh approval ID + dependent outcome for `retry`/`dispose` (reconcile consumers before `dispose` on confirmed acceptance); never reset River manually. Views exclude disposed jobs and cover retained jobs only ([`repair_test.go`](../../examples/messaging/orders/integration/repair/repair_test.go), [`publication_repair_test.go`](../../examples/invitations/integration/publication_repair_test.go)): empty results never prove publication — verify via owner, retained stream, or archive.

### Check the stream and consumer

Check bounds, retention, deliveries, pending ACKs, generation, and `JS_ADVISORIES` via JetStream exporter or `nats stream info` / `nats consumer info` (lost final delivery + missing advisory can leave pending/ACK floor looking healthy). Search VictoriaLogs for `inbox_quarantined`, `inbox_uncertain`, `inbox_ack_uncertain`, `inbox_retry`, `inbox_redelivery`, then query [`sql/inbox_diagnostics.sql`](sql/inbox_diagnostics.sql) on consumer primary:

1. **`diagnostics.inbox_receipts`** by `(logical_consumer, event_id)`: verify local effect/continuation (mail receipt proves handoff only — check mail separately).
2. **`diagnostics.inbox_quarantine`**: inspect open cases/active decisions (malformed events use consumer, stream, generation, sequence) via `audit-redrive`/`inbox-redrive`; reconcile active attempts (`Action: reconcile`), then authorize bounded `redrive` for stored consumer or `discard` with dependents — never republish publicly.
3. **`diagnostics.inbox_subscription`**: check generation, coverage, pending count, deadline; run `audit-reconcile`/`inbox-reconcile` with registered identity (captures retained unresolved messages past window with `failure_code='missing'` without mutating business state; re-inspect before redrive — late commit remains possible).
4. **`diagnostics.inbox_reconcile_gaps`**: escalate open ranges, preserve unverified ranges, fence divergent restores ([messaging recovery](../architecture/messaging/recovery.md), [Inbox reconciliation](../../internal/platform/inbox/reconcile/README.md)).

## Saga: uncertain payment and held reservation

**Hold the reservation until Inventory applies a verified payment decision.** Timeouts, empty backlogs, and negative provider lookups never prove an outcome.

### Check the exact reservation

Query each primary with its diagnostic login — start with [held reservations](sql/inventory_saga.sql) (`decision_outcome IS NULL`) or [open payments](sql/payments_saga.sql) (`status NOT IN ('succeeded', 'declined')`), binding identical `(tenant_id, reservation_id, order_id)` (views retain settled rows):

```sql
-- Payments
SELECT * FROM diagnostics.payments_saga
WHERE tenant_id = $1 AND reservation_id = $2 AND order_id = $3;

-- Inventory
SELECT * FROM diagnostics.inventory_saga
WHERE tenant_id = $1 AND reservation_id = $2 AND order_id = $3;
```

Missing payment may mean stock was reserved before payment started; confirm with owner. Leave outcome unknown if either record is missing, a legacy payment lacks an order, or evidence conflicts. Never reuse a reservation for another payment.

### Choose the next payment action

Run [`payment-recover`](../../examples/payments/README.md) (`action: inspect`, recovery role) for `had_uncertain`, charge/job details, and `expected_*` fields (a job can exist before worker records its ID; wait for `running` jobs to finish/rescue; [`recover.go`](../../examples/payments/recover/recover.go) re-checks state and budget):

| Payment state | Next safe action |
| --- | --- |
| `pending` / `retryable`, no uncertainty | [Worker](../../examples/payments/worker/worker.go) POSTs before `pay_by`. After definitive `429` exhaustion, fix rate limit and approve `retry_pre_dispatch` if eligible (expired retryable with prior dispatch & no charge ID records pre-send decline without POST). Local `confirm_declined` needs 0 dispatches, no charge ID, no uncertainty. |
| `processing` with known charge | Direct response may have `had_uncertain = false`; worker polls charge via GET. Keep holding stock. |
| `dispatching`, `reconciling`, `uncertain` | Let attempt settle; auto-recovery polls charge. Without known ID, confirmed negative lookup past provider visibility delay allows guarded POST under same scope, request hash, idempotency window, deadline, and dispatch cap. |
| `needs_reconciliation` or stopped job after possible dispatch | `requeue_inquiry` allows one RO inquiry if eligible; `confirm_succeeded`/`confirm_declined` require `require_provider_check: true` + RO `OperatorProvider` key. Inconclusive evidence leaves payment open. |

### Trace the terminal fact through Inventory

1. **Payments fact:** Require `status = fact_outcome` (`succeeded`/`declined`) and matching non-null `outcome_event_id = fact_event_id`. Escalate missing facts/bindings to Payments — never repeat the charge to fix delivery.

2. **Publication:** Retained `completed` Outbox job with `outbox_stream = 'PAYMENTS'` and positive `outbox_sequence` proves broker acceptance; check [`diagnostics.outbox_payments`](sql/outbox_payments.sql), relay health, and retained stream otherwise (pruned jobs leave publication unverified in SQL — verify original event before replay).

3. **Inbox receipt:** Query [`sql/inbox_diagnostics.sql`](sql/inbox_diagnostics.sql) on Inventory for `fact_event_id`:

   ```sql
   SELECT * FROM diagnostics.inbox_receipts
   WHERE logical_consumer = 'inventory.payment_outcome' AND event_id = $1;
   ```

4. **Missing receipt with held reservation:** Check subscriber, stream generation, quarantine, and gaps; for confirmed publications past window, run Inventory `inbox-reconcile`, match `(event_id, consumer, generation, sequence)`, and inspect/redrive via `inbox-redrive`. Escalate gaps/conflicts.

5. **Application:** Re-read both Inventory views — require exact receipt and `decision_event_id = fact_event_id`: `succeeded` → `confirmed` + `payment_settled`; `declined` → `released` + `payment_declined` (or `cancelled_before_payment` on pre-send rejection / local decline). Check [Inventory](../../examples/inventory/README.md) on disagreement ([`saga_signals_test.go`](../../examples/inventory/integration/saga_signals_test.go)).

## Least-privilege read-only SQL access

Install only views matching installed tables (one publisher view per DB). PostgreSQL checks the view owner's privileges: keep the diagnostic login free of role memberships, `app`/`migrations` access, and direct table grants (direct grants leak private fields and break migration checks); keep app/worker roles unchanged.

One-time DBA install in **invitations** (run `psql` from repo root; manage login auth via secret manager; schema `diagnostics` is reserved for reviewed views):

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

Views span the service (grant per view if duties differ). Query over a fresh read-only connection:

```sql
BEGIN READ ONLY;
SET LOCAL app.op_ref = '0123456789abcdef';
SELECT * FROM diagnostics.request_receipt_by_op_ref;
SELECT * FROM diagnostics.mail_backlog;
COMMIT;
```

* **Ownership:** Keep `diagnostics` owned by DBA; migrator holds `USAGE, CREATE` strictly inside the install/update transaction (permanent ownership or create rights outside `app`/`migrations` cause `postgres_target`).
* **Updates:** Apply compatible view updates in the same temporary-grant/revoke transaction; coordinate drop/replace before breaking table DDL (preserving mail, jobs, receipts). Test a fresh diagnostic connection, verify direct table access fails, and rerun migration verification before resuming service.
