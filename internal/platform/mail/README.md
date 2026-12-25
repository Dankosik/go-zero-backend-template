# Transactional mail delivery

[Catalog](../README.md) · [Durable local jobs](../jobs/README.md) · [Invitations local job](../../../examples/invitations/jobs/README.md) · [Invitations event mail](../../../examples/invitations/events/mail/README.md) · [Booking example](../../../examples/booking/jobs/README.md)

**Promise.** One winning business write or Inbox receipt commits ≤1 obligation in `app.mail_deliveries` and 1 `mail_send_v1` River job (`mail` queue). APIs never call external networks inside PostgreSQL tx and never link transports or templates. Before the first send, the worker records non-secret `dedupe_scope` (provider, normalized endpoint, account ID — key rotation within the same account preserves scope) and wire `request_sha256` (including `From` and effective `ReplyTo`). After a lost reply, retries reuse `Idempotency-Key` (`delivery_id`) only if `dedupe_scope`, `request_sha256`, `send_by`, and `IdempotencyWindow()` all hold at transition into `dispatching`; otherwise (or on zero-window providers) the worker halts in `needs_reconciliation` before any network call.

## Package layout

| Subpackage | Responsibility |
| --- | --- |
| [enqueue](enqueue/) (`mailenqueue`) | `Spec`, `Args`, `RecordTx`, `AccessSQL`, [schema.sql](enqueue/schema.sql) (`attempt_count = 0`, `uncertain_since IS NULL` on `pending` across Booking, Invitations, [Event Mail](../../../examples/invitations/events/mail/README.md#upgrade-and-pending-delivery-invariant); verified in [mail_grants_test.go](../../../tests/messaging/database/mail_grants_test.go)). Uses [enqueue.NewInserter](../jobs/enqueue/client.go) (`traceparent`/`op_ref`); no provider deps. |
| [template](template/) (`mailtemplate`) | Immutable versioned `text/template` + `html/template` (`missingkey=error`, HTML escaping, CRLF subject reject, body caps); ship new versions rather than editing in place. |
| [worker](worker/) | One prep path: local `PrepareTx` (locks source in claim tx) or remote `Prepare` (before claim tx). Checks deadline/scope/hash under delivery lock; sends after commit; `Tx 2` stores outcome + completes job (uncertain commit → reconciliation). [errors.go](worker/errors.go) owns all 13 `mail_*` `jobs.ReasonError` sentinels (no `jobs` import): `ErrRejected`, `ErrAuthOrDomain`, `ErrRateLimited`, `ErrUnavailable`, `ErrUnconfirmed`, `ErrInvalidReply`, `ErrConcurrent`, `ErrConflict`, `ErrRenderFailed`, `ErrReconciliationRequired`, `ErrRevokedAfterUncertain`, `ErrRecipientMissing`, `ErrSourceUnavailable`. |
| [resend](resend/) | Resend `POST /emails` on [providerhttp](../providerhttp/README.md) + [secretfile](../secretfile/secret.go), non-secret `AccountID` for `DedupeScope()`, `16 KiB` cap, redacted `Client` (`String`/`GoString`/`LogValue`), `CloseIdleConnections()`, `User-Agent`, `Idempotency-Key`, `X-Entity-Ref-ID`, tags, `22h` replay budget inside Resend's `24h` retention, plus operator `Retrieve`/`VerifyDelivery` (`GET /emails/{id}` via `*http.Client.Do`). |
| [resendworker](resendworker/) | Local Resend assembly (`Config`, `Local{CheckAccess, PrepareTx}`, `Main`, `RunWithConfig`, `Run`) over [jobs.MainWith](../jobs/command.go) (`-f`, telemetry, pool, shutdown, grant check, deferred `CloseIdleConnections()`, stop budgets). Custom `jobs.Registry` or remote `Prepare` uses `worker/`. Keeps `enqueue`, `worker`, `resend`, `recover` free of `go-zero/core/proc`. |
| [recover](recover/) (`mailrecover`) | Audited operator recovery (`Inspect`, `Run`, `CheckAccess`, `MainWith`, [schema.sql](recover/schema.sql)): decision matrix, `mail_deliveries → river_job` lock order, idempotent `decision_id` replay after `ErrOutcomeUnknown`, tag check ([resendcmd](recover/resendcmd/command.go) closes idle sockets; aborted `GET` → `ErrUnavailable`), single-reissue uniqueness, no `go-zero/core/proc`. |

## Provider boundary

```go
type Outbound struct {
	RequestSHA256 [32]byte
	Send          func(ctx context.Context) (SendResult, error)
}

type Transport interface {
	DedupeScope() string
	IdempotencyWindow() time.Duration
	Prepare(req ProviderRequest) (Outbound, error)
}
```

* **`Prepare` & zero-window:** Hash exact wire payload (incl. transport `From`/fallback `ReplyTo`) so `Tx 1` and HTTP match. Providers without idempotency keys (e.g. Yandex Cloud Postbox `SendEmail`, SMTP) return `IdempotencyWindow() == 0` and `DedupeScope() == ""`; startup rejects positive window with empty scope, and lost replies auto-escalate to `needs_reconciliation`.
* **Errors:** Return `*mailworker.SendError{Kind: ...}` (e.g. `OutcomeRateLimited`); worker maps `Kind` to [reason](worker/errors.go) even when wrapped (unknown/unclassified → `mail_unconfirmed`). Use pre-acceptance refusal only when provider guarantees non-acceptance; later `OutcomeUnavailable` never clears `uncertain_since` or downgrades `uncertain` to `retryable`.
* **Resend specifics ([resend/client.go](resend/client.go)):** Rejects control chars in API keys at setup (preserves spaces/punctuation after [secretfile](../secretfile/secret.go) strips trailing LF/CRLF). Fingerprint = `Idempotency-Key || 0x00 || JSON body` (keep `encoding/json` output stable for active deliveries). `POST 200/201` and `GET 200` allow extra fields, reject duplicate JSON keys (incl. inside tags). Resend ID: ≤256B ([approval.go](recover/approval.go)), non-empty UTF-8, single URL path segment (no outer whitespace, control chars, spaces, `/`, `\`, `?`, `#`, `.`, `..`). `GET` must match requested ID; `VerifyDelivery` requires matching `delivery_id` tag and rejects conflicting tags. Bad ID/duplicate key on `POST 200/201` → `mail_invalid_reply` (keep key/scope/hash); failed recovery check leaves delivery unresolved. HTTP `409`: only decoded `concurrent_idempotent_requests` allows replay retry; all other `409`s require reconciliation.
* **Custom adapter checklist:** Build on [providerhttp](../providerhttp/README.md) (TLS 1.2+, proxy isolation, no redirects, bounded reads, single-dispatch `GetBody = nil`, monotonic `ErrPreSend`/`ErrUnconfirmed`) and prove on local HTTPS fixture + real PostgreSQL:
  1. Return only `*mailworker.SendError{Kind: ...}` (or Mail `Retrieve`/`VerifyDelivery` sentinels); zero keys, recipients, redirect `Location`, or raw provider text in errors, River `errors`, logs, spans, metrics, or `mailrecover`.
  2. Hash exact wire bytes (`From`/`ReplyTo`) + key; non-secret `DedupeScope()`; expose `CloseIdleConnections()`; zero-window returns `0` + `""`.
  3. Aborted `GET` stays `ErrUnavailable` (never confirms/rejects/sends) and rejects mismatched ID or conflicting `delivery_id` tags. Kill worker between accept and `Tx 2`: verify unchanged replay (2 requests, 1 accepted), changed recipient (`mail_conflict`, 0 extra sends), revoked/deleted source (`mail_revoked_after_uncertain`, 0 extra sends), and post-uncertainty dial error (uncertainty preserved).

## Failure classification and operator inspection

| Outcome / worker reasons | DB status | River state | Action |
| --- | --- | --- | --- |
| Queued pre-`Tx 1` | `pending` (`attempt_count = 0`, `uncertain_since IS NULL`, `river_job_id IS NULL`) | `available`/`scheduled`/`retryable`/`discarded` | Fix DB/worker; if `discarded` before `send_by`, `retry`. |
| In-flight or `Tx 2` failure | `dispatching` (`active_attempt_id IS NOT NULL`, `uncertain_since` may be `NULL`) | `running`/`retryable`/`discarded` | Never mutate `running`; once `discarded`, treat as uncertain. |
| Accepted (`200`/`201` valid ID) | `accepted` (`provider_message_id` set) | `completed` | Optional operator `GET /emails/{id}` (`last_event`). |
| Revoked/expired pre-uncertainty | `cancelled` (`uncertain_since IS NULL`) | `completed` | Terminal (or authorized `reissue` after expiry). |
| Permanent (`400`/`422`, render: `mail_rejected`, `mail_render_failed`) | `failed_permanent` | `cancelled` (`-1`) | Fix data or ship new template version; `reissue`/`dispose`. |
| Pre-send/transient (`429`, `401`/`403`, dial/TLS/pre-cancel, contact/source: `mail_auth_or_domain`, `mail_rate_limited`, `mail_unavailable`, `mail_recipient_missing`, `mail_source_unavailable`) | `retryable` (`uncertain_since IS NULL`; stays `uncertain` if previously uncertain) | `retryable`/`discarded` | Fix root cause before `send_by`; `retry` only while `uncertain_since IS NULL`. |
| Lost reply/crash in window (`mail_unconfirmed`, `mail_invalid_reply`, `mail_concurrent`) | `uncertain` (`uncertain_since` set) | `retryable`/`discarded` | Auto-retry reuses key if scope/hash/`send_by`/window match; if `discarded` in window, `retry_idempotent`. |
| Past/zero window, drift, `409` conflict, `422`/expiry/revocation post-uncertainty (`mail_conflict`, `mail_reconciliation_required`, `mail_revoked_after_uncertain`) | `needs_reconciliation` | `cancelled` (`-1`) | Inspect provider under original `dedupe_scope`/`delivery_id`, then `confirm_accepted` (`VerifyDelivery`), `dispose`, or risk-acknowledged `reissue`. |

Full 10-row delivery × River decision matrix, crash guarantees, and backlog query: [mail recovery](recover/README.md).

## Local evidence vs live qualification

Local fixtures ([transport_scenarios_test.go](resend/transport_scenarios_test.go), [dispatch_internal_test.go](resend/dispatch_internal_test.go), [Invitations](../../../examples/invitations/integration/mail_http_recovery_test.go), [Booking](../../../examples/booking/integration/mail_http_recovery_test.go)) do not prove live provider semantics. Qualify against the live provider before production:

1. Template rendering in a disposable mailbox (e.g. Mailpit).
2. Live idempotency: retention vs `IdempotencyWindow()`, key rotation under same `AccountID`, `Idempotent-Replayed` and `409` conflicts, `GET /emails/{id}` visibility lag and `delivery_id` tag retention using a separate read-only operator key.
3. Domain-scoped `sending_access` key against Resend sinks (`delivered+smoke@resend.dev`, `bounced+smoke@resend.dev`) + `GET /emails/{id}`.
4. Receipt at an approved test mailbox confirming inbox delivery and `SPF`/`DKIM`/`DMARC` pass.
