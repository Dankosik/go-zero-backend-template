# Mail delivery recovery

[Mail delivery](../README.md) · [Durable local jobs](../../jobs/README.md) · [Messaging recovery](../../../../docs/architecture/messaging/recovery.md)

**Promise.** Inspect unresolved deliveries without exposing recipients, subjects, bodies, or secrets, and apply one atomic audited PostgreSQL transition (`retry`, `retry_idempotent`, `confirm_accepted`, `dispose`, `reissue`) per approved `decision_id`. Mutations lock `app.mail_deliveries` → `app.river_job` (matching [mailworker](../worker/worker.go)), reject `running` jobs, never clear `uncertain_since`, and stay idempotent across lost `COMMIT` replies (`ErrOutcomeUnknown`).

## Decision matrix

Classify uncertainty from status and timestamps, never `last_error_code` alone (`mail_recipient_missing` after lost reply keeps `status = 'uncertain'`; attempt-1 `Tx 2` failure leaves `status = 'dispatching'` with `uncertain_since IS NULL`):

* `had_uncertain = status IN ('dispatching', 'uncertain', 'needs_reconciliation') OR uncertain_since IS NOT NULL`
* `effective_uncertain = COALESCE(uncertain_since, last_attempted_at, first_attempted_at)`

| `app.mail_deliveries` | `app.river_job` | State | Permitted action |
| --- | --- | --- | --- |
| `accepted` | `completed` (or `cancelled`/`discarded` post-`confirm_accepted`, or pruned after 7d) | Confirmed; `provider_message_id` stored | None; optional `GET /emails/{id}` via operator key. Same ID is no-op; different ID → `ErrConflict`. |
| `cancelled` | `completed` (or pruned) | Never uncertain; terminal cancel (`revoked`/`expired`/`operator_disposed`) | None, or authorized `reissue` (new `delivery_id`, `send_by`) after expiry. |
| `pending`/`retryable` (`uncertain_since IS NULL`) | `scheduled`/`retryable`/`pending` (`available` queued) | Never accepted (`attempt_count = 0` or pre-accept `401`/`403`/`429`/dial/TLS) | Fix root cause (contact, key, domain, TLS/network) and let River retry, or accelerate with `retry` before `send_by`. |
| `pending`/`retryable` (`uncertain_since IS NULL`) | `discarded` | Never accepted; attempts exhausted (~4h15m, 10 attempts `n^4`) | Before `send_by` with valid `Prepare`: `retry` (`JobRetryTx`, `max_attempts + 1`). Past `send_by`: `dispose`/`reissue`. |
| `failed_permanent` | `cancelled` (or crash-stranded `discarded`) | Never uncertain; `400`/`422` or template/input error | `retry` forbidden. Fix data or ship new template version, then `reissue`/`dispose`. |
| `dispatching` / any | `running` | Active claim; HTTP may be in flight | All mutations forbidden (`ErrRunning`). Restore leader if missing; wait for `JobRescuer` + `DispatchSettleWait`. |
| `uncertain`/`dispatching` (in `IdempotencyWindow`, pre-`send_by`, matching `dedupe_scope` & `request_sha256`) | `discarded`/`retryable`/`scheduled`/`pending` | Possible accept; `Idempotency-Key = delivery_id` replay safe | `retry_idempotent` only (plain `retry` refused). After `mail_recipient_missing` post-uncertainty, only exact original email matches `request_sha256`. |
| `uncertain`/`dispatching` (past/zero window, past `send_by`, or scope/hash drift) | `discarded`/`retryable` | Possible accept; replay unsafe | `retry`/`retry_idempotent` forbidden. Reconcile in original `dedupe_scope`, then `confirm_accepted`, `dispose`, or risk-acknowledged `reissue`. |
| `needs_reconciliation` (open) | `cancelled` (or crash-stranded `discarded`) | Auto-dispatch stopped; outcome unconfirmed | `retry`/`retry_idempotent` forbidden. Inspect provider under original `dedupe_scope`/`delivery_id`: `confirm_accepted` (`Retrieve` tag match where supported), `dispose`, or `reissue` (`risk_acknowledged = true`, `dependent_outcome`). |
| `needs_reconciliation` (closed by `dispose`/`reissue`) | `cancelled`/`discarded` | Disposition or replacement recorded | Closed. Only late `confirm_accepted` allowed (preserves `uncertain_since`, sets `duplicate_risk` if reissued). |

## Verification modes and recovery paths

* **`confirm_accepted`:** `require_provider_check: true` enforces Resend POST/GET ID rules plus matching message ID, `delivery_id` tag, and `dedupe_scope` (`provider_retrieved`). Independent proof in `evidence_ref` records `operator_asserted` without HTTP (does not prove lookup support; requires independent evidence).
* **1. Mail job retry (`retry` / `retry_idempotent`):** Re-enables River job via [jobs/repair.RetryTx](../../jobs/repair/retry.go) under same `delivery_id`/`Idempotency-Key` (savepoint rollback, shared River client). Checks local eligibility in tx or remote source pre-tx; worker rechecks eligibility and `send_by` before send.
* **2. Inbox redrive (`internal/platform/inbox/redrive`):** Only for failures *before* committing `app.inbox` + `app.mail_deliveries` + `app.river_job`; once committed, redrive hits `inbox.ApplyTx` and `UNIQUE (delivery_key)` without resetting mail.
* **3. Reissue (`reissue`):** Freezes prior obligation, cancels open River job, writes `app.mail_delivery_recovery` (`UNIQUE (delivery_id) WHERE action IN ('dispose', 'reissue')`), and atomically inserts new `app.mail_deliveries` (`delivery_key = 'reissue:' || decision_id`) + `mail_send_v1`.

## Inspection, schema, and CLI

* **Snapshots & reasons:** `Inspect` and decision readback use one PostgreSQL snapshot (mutations recheck under locks). `last_error_code` shows only [known Mail reasons](../worker/errors.go) (unknown historical values → `mail_unknown`, null omitted) without altering rows — use `inspect`, never raw columns that older adapters may have polluted.
* **Sources:** [Local commands](resendcmd/command.go) check source inside tx; [event-driven command](../../../../examples/invitations/events/mail/cmd/mail-recover/main.go) resolves address over mTLS before write lock and rejects prepared-delivery drift (inspect reads stored evidence only; committed decisions replay with source offline; worker rechecks before send).
* **Schema & backlog:** Copy [schema.sql](schema.sql) alongside [mailenqueue/schema.sql](../enqueue/schema.sql) (additive on deployed DBs; `<owner>_worker` from `current_database()` gated on `USAGE` on `app`); postconditions in [River and Mail migrations](../../jobs/migrate/README.md). Open unresolved backlog (no recipients/secrets, excludes closed `dispose`/`reissue`): [mail_backlog.sql](../../../../docs/operations/sql/mail_backlog.sql).
* **CLI (`mailrecover.MainWith` — [Invitations](../../../../examples/invitations/jobs/cmd/mail-recover/main.go), [Booking](../../../../examples/booking/jobs/cmd/mail-recover/main.go)):**
  * One `-f` config file; [runner](../../recovery/command.go) checks [ApprovalFile](../../recovery/approval.go) (regular file, no group/other bits — `0400`/`0600`; rejects extra YAML docs/unknown fields) and `Actor == Operator` before building deps. Separate worker `sending_access` (`Mail`) from operator read-only verification (`OperatorMail`).
  * Installs [safelog](../../runtime/safelog/log.go) on stderr pre-parse, suppresses parser output, reserves stdout for JSON report, handles `SIGINT`/`SIGTERM` without `go-zero/core/proc`.
  * Signal/deadline during inspect → stderr error, no report; source timeout with live ctx → stored evidence with `eligibility_reason: mail_unavailable`; post-commit cancel preserves decision.
  * On `mail_recovery_outcome_unknown`, run `inspect` or replay exact `decision_id` (matches persisted `expected_*`, `verification_mode`, replacement `template_version`/`send_by`; `budget` is per-call) → returns `already_applied: true` from PostgreSQL without re-calling provider or repeating `JobRetryTx`/`reissue`; conflicting payload returns `mail_recovery_conflict`.
  * Examples reuse `<owner>_worker` (like `orders-repair`, `audit-redrive`); production needing DB separation between dispatch and audit writes adds a dedicated recovery login.
