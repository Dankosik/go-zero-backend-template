# Mail delivery recovery

[Mail delivery](../README.md) · [Durable local jobs](../../jobs/README.md) · [Messaging recovery](../../../../docs/architecture/messaging/recovery.md)

**Promise.** Operators inspect unresolved deliveries without exposing recipient addresses, subjects, bodies or provider secrets, and apply one audited, atomic PostgreSQL transition (`retry`, `retry_idempotent`, `confirm_accepted`, `dispose` or `reissue`) per approved `decision_id`. All mutations lock `app.mail_deliveries` first and `app.river_job` second (matching [mailworker](../worker/worker.go) to prevent deadlocks), reject `running` jobs, never clear `uncertain_since`, and remain idempotent across lost `COMMIT` replies (`ErrOutcomeUnknown`).

## Decision matrix

Determine uncertainty from both status and timestamp: `had_uncertain = status IN ('dispatching', 'uncertain', 'needs_reconciliation') OR uncertain_since IS NOT NULL`, with `effective_uncertain = COALESCE(uncertain_since, last_attempted_at, first_attempted_at)`. Do not classify from `last_error_code` alone: a missing contact (`mail_recipient_missing`) after a lost reply keeps `status = 'uncertain'`, and a `Tx 2` failure on attempt 1 leaves `status = 'dispatching'` with `uncertain_since IS NULL`.

| `app.mail_deliveries` | `app.river_job` | Known state | Permitted operator action |
| --- | --- | --- | --- |
| `accepted` | `completed` (or `cancelled`/`discarded` after `confirm_accepted`, or pruned after 7 days) | Provider confirmed acceptance; `provider_message_id` is stored | None. Optional `GET /emails/{id}` with a separate operator key. Re-confirming the same ID is a no-op; a conflicting ID fails with `ErrConflict`. |
| `cancelled` | `completed` (or pruned) | Never sent uncertainly; terminal local cancellation (`revoked`, `expired`, `operator_disposed`) | None, or `reissue` (new `delivery_id` and `send_by`) if the business rule authorizes a fresh send after expiry. |
| `pending` or `retryable` (`uncertain_since IS NULL`) | `scheduled` / `retryable` / `pending` (`available` already queued) | Never accepted by provider (`attempt_count = 0` or confirmed pre-acceptance refusals `401`/`403`/`429`/pre-send dial or TLS failure) | Repair root cause (contact row, key, domain, TLS/network) and let River retry, or accelerate `scheduled`/`retryable`/`pending` with `retry` before `send_by`. |
| `pending` or `retryable` (`uncertain_since IS NULL`) | `discarded` | Never accepted; River exhausted attempts (~4h15m across default 10 attempts with `n^4` backoff) | Before `send_by` with valid eligibility (`Prepare`): `retry` (`JobRetryTx`, `max_attempts + 1`). Past `send_by`: `dispose` or `reissue`. |
| `failed_permanent` | `cancelled` (or crash-stranded `discarded`) | Never sent uncertainly; `400`/`422` or template/input failure | `retry` forbidden. Fix business data or ship a new immutable template version, then `reissue` or `dispose`. |
| `dispatching` / any | `running` | Worker holds active claim; external HTTP may be in flight | All mutating actions forbidden (`ErrRunning`). Restore leader if missing and wait for `JobRescuer` plus `DispatchSettleWait`. |
| `uncertain` or `dispatching` (inside `IdempotencyWindow`, before `send_by`, matching `dedupe_scope` and `request_sha256`) | `discarded` / `retryable` / `scheduled` / `pending` | Provider may have accepted; idempotent replay under `Idempotency-Key = delivery_id` is still safe | Explicit `retry_idempotent` only (plain `retry` refused). If `mail_recipient_missing` occurred after uncertainty, only restoring the exact original email matches `request_sha256`. |
| `uncertain` or `dispatching` (past window, zero-window transport, past `send_by`, or scope/hash drift) | `discarded` / `retryable` | Provider may have accepted; automatic/idempotent replay is unsafe | `retry` and `retry_idempotent` forbidden. Reconcile in original `dedupe_scope`, then `confirm_accepted`, `dispose` or risk-acknowledged `reissue`. |
| `needs_reconciliation` (open) | `cancelled` (or crash-stranded `discarded`) | Automatic dispatch stopped; external outcome unconfirmed | `retry` and `retry_idempotent` forbidden. Inspect provider under original `dedupe_scope` / `delivery_id`: `confirm_accepted` (verified via `Retrieve` tag match where supported), `dispose`, or `reissue` with `risk_acknowledged = true` and `dependent_outcome`. |
| `needs_reconciliation` (closed by `dispose`/`reissue`) | `cancelled` / `discarded` | Owner recorded final disposition or replacement | Closed. Only late `confirm_accepted` is permitted (records acceptance while preserving `uncertain_since` and setting `duplicate_risk` if already reissued). |

## Three distinct recovery operations

For `confirm_accepted` with `require_provider_check: true`, Resend applies the same message ID rules to POST results and GET lookups. A matching message ID, delivery tag and deduplication scope are required for `provider_retrieved`. If a trusted operator supplies independent evidence instead, record its reference in `evidence_ref`. The resulting `operator_asserted` decision makes no HTTP request and does not establish that the ID supports a provider lookup. Use that mode only when independent evidence establishes acceptance.

1. **Mail job retry (`retry` / `retry_idempotent`)** re-enables the existing River job through [jobs/repair.RetryTx](../../jobs/repair/retry.go) under the same `delivery_id` and `Idempotency-Key`, rolling back the savepoint if any River postcondition fails while reusing one process-level River client. Recovery checks local eligibility inside the transaction or looks up a remote source before the transaction. The worker checks eligibility and `send_by` again before contacting the provider.
2. **Inbox event redrive (`internal/platform/inbox/redrive`):** applies only when an event failed *before* committing `app.inbox` + `app.mail_deliveries` + `app.river_job`. Once committed, redelivery or Inbox redrive matches the existing receipt (`inbox.ApplyTx`) and `UNIQUE (delivery_key)` and never restarts or resets an uncertain or failed mail delivery.
3. **New authorized send (`reissue`):** freezes the prior obligation, cancels any open River job for it, records the link in `app.mail_delivery_recovery` (`UNIQUE (delivery_id) WHERE action IN ('dispose', 'reissue')`), and inserts a new `app.mail_deliveries` row (`delivery_key = 'reissue:' || decision_id`) and `mail_send_v1` job atomically.

## Sources and consistent reports

`Inspect` and the readback of a committed decision use a single PostgreSQL snapshot for the delivery, its River job and the decision history. A new operator action checks the expected state again under locks. The report can be out of date by the time the operator acts.

Reports show only [known Mail reasons](../worker/errors.go) in `last_error_code`. A historical value outside that set appears as `mail_unknown`. A null code is omitted. Inspection leaves stored evidence intact. Use the status and uncertainty timestamps to decide whether another send is safe. For a delivery in the backlog below, use `inspect` to read its reason. Older adapters may have stored private text in the raw column.

The [local commands](resendcmd/command.go) share Resend configuration and verification. Their product-specific preparation reads the current source inside the transaction. The [event-driven command](../../../../examples/invitations/events/mail/cmd/mail-recover/main.go) resolves the address over mTLS before taking a write lock, then rejects changes to the prepared delivery. Inspection in this mode reports stored evidence only. A committed decision can be replayed while the source is offline. The mail worker always checks eligibility again before sending.

## Schema, open backlog and one-shot command

Add [schema.sql](schema.sql) verbatim alongside [mailenqueue/schema.sql](../enqueue/schema.sql) for fresh databases (for already-deployed products, append an additive migration creating `app.mail_delivery_recovery`, its indexes and role grants without editing applied SQL). `schema.sql` derives `<owner>_worker` from `current_database()` and verifies explicit `USAGE` on `app`, and [jobs/migrate.River](../../jobs/migrate/mail.go) verifies `app.mail_delivery_recovery` columns, constraints, indexes and exact `aclexplode` grants alongside `app.mail_deliveries` automatically on every migration and release run.

Query open deliveries requiring attention without exporting recipient addresses or credentials:

```sql
SELECT d.delivery_id, d.source_kind, d.source_id, d.status, d.dedupe_scope,
       d.attempt_count, d.uncertain_since, d.last_attempted_at, d.send_by,
       d.river_job_id,
       j.id AS matched_job_id, j.state AS job_state, j.attempt AS job_attempt,
       j.max_attempts, j.metadata->>'op_ref' AS op_ref
FROM app.mail_deliveries d
LEFT JOIN LATERAL (
    SELECT id, state, attempt, max_attempts, metadata
    FROM app.river_job
    WHERE (d.river_job_id IS NOT NULL AND id = d.river_job_id)
       OR (d.river_job_id IS NULL AND kind = 'mail_send_v1' AND queue = 'mail'
           AND args @> jsonb_build_object('delivery_id', d.delivery_id::text))
    ORDER BY id DESC LIMIT 1
) j ON true
WHERE d.status NOT IN ('accepted', 'cancelled')
  AND NOT EXISTS (
    SELECT 1 FROM app.mail_delivery_recovery r
    WHERE r.delivery_id = d.delivery_id AND r.action IN ('dispose', 'reissue')
)
ORDER BY d.created_at;
```

Wire a service command with `mailrecover.MainWith` as in [Invitations](../../../../examples/invitations/jobs/cmd/mail-recover/main.go) and [Booking](../../../../examples/booking/jobs/cmd/mail-recover/main.go). Pass exactly one configuration file with `-f`. The [recovery runner](../../recovery/command.go) checks the [approval file](../../recovery/approval.go) and matches `Actor` to `Operator` before building dependencies. Use a readable regular file with no group or other permission bits. Modes `0400` and `0600` are recommended. Extra documents and unknown fields are rejected. Keep the worker's `sending_access` key (`Mail`) separate from the operator's read-only verification key (`OperatorMail`).

The runner installs [safelog](../../runtime/safelog/log.go) on stderr before parsing flags, suppresses raw parser output and reserves stdout for a successful JSON report. It handles `SIGINT` and `SIGTERM` without linking `go-zero/core/proc`. If a signal or the command deadline interrupts inspection, the command exits with an error on stderr and no report. A source lookup timeout while the inspection context remains active still returns the stored evidence with `eligibility_reason` set to `mail_unavailable`. Cancellation after a confirmed commit preserves the decision.

If a command returns `mail_recovery_outcome_unknown` (lost `COMMIT` reply), run `inspect` or re-run the exact same `decision_id`: a committed decision is matched against persisted decision identity (including `expected_*`, `verification_mode`, and replacement `template_version`/`send_by`; `budget` is a per-call cap) and returns `already_applied: true` directly from PostgreSQL without re-calling the provider or repeating `JobRetryTx`/`reissue`; a different request under the same `decision_id` returns `mail_recovery_conflict`.

The template examples reuse `<owner>_worker` for recovery (matching `orders-repair` and `audit-redrive`); production environments requiring database-level separation between background dispatch and operator audit writes should introduce a dedicated recovery login separately.
