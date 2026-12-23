# Transactional mail delivery

[Catalog](../README.md) · [Durable local jobs](../jobs/README.md) · [Invitations local job](../../../examples/invitations/jobs/README.md) · [Invitations event mail](../../../examples/invitations/events/mail/README.md) · [Booking example](../../../examples/booking/jobs/README.md)

**Promise.** One winning business write or Inbox receipt records at most one logical mail obligation in `app.mail_deliveries` and one `mail_send_v1` River job in the `mail` queue. The API never performs network calls inside its PostgreSQL transaction and never links the mail transport or templates. Before the first external call, the worker records a non-secret `dedupe_scope` (provider, normalized endpoint and account identifier—never secrets, so API key rotation inside the same account preserves scope) and the SHA-256 fingerprint (`request_sha256`) of the actual wire request including `From` and effective `ReplyTo`. Within a provider's verified idempotency window, retries after a lost reply reuse the original `Idempotency-Key` (`delivery_id`) only when `dedupe_scope`, `request_sha256`, `send_by` and the idempotency window all hold at the exact database transition into `dispatching`. Otherwise—or on a provider without idempotency keys—the worker halts in `needs_reconciliation` before any network call.

## Package layout

* [enqueue](enqueue/) (`mailenqueue`) provides `Spec`, `Args`, `RecordTx`, `AccessSQL` and [schema.sql](enqueue/schema.sql) (enforcing `attempt_count = 0` and `uncertain_since IS NULL` for every `pending` delivery across Booking Jobs, Invitations Jobs and [Event Mail](../../../examples/invitations/events/mail/README.md#upgrade-and-pending-delivery-invariant), verified in [mail_schema_test.go](../../../tests/messaging/database/mail_schema_test.go)). Use [enqueue.NewInserter](../jobs/enqueue/client.go) in both API and Inbox producers. Its insert middleware attaches `traceparent` and `op_ref` once. The mail producer has no provider dependencies.
* [template](template/) (`mailtemplate`): versioned `text/template` and `html/template` sets with `missingkey=error`, HTML escaping, CRLF subject rejection and body size caps. Treat shipped versions as immutable; add a new version instead of editing an active one in place.
* [worker](worker/) accepts exactly one preparation path. Local `PrepareTx` reads and locks the source inside the delivery claim transaction. Remote `Prepare` calls the source before opening that transaction. Both paths check the deadline, deduplication scope and request hash under the delivery lock. The provider call runs after commit. A second transaction stores its result and completes the River job on acceptance. An uncertain commit requires reconciliation. [errors.go](worker/errors.go) owns the `mail_*` attempt reason sentinels (`ErrRejected`, `ErrAuthOrDomain`, `ErrRateLimited`, `ErrUnavailable`, `ErrUnconfirmed`, `ErrInvalidReply`, `ErrConcurrent`, `ErrConflict`, `ErrRenderFailed`, `ErrReconciliationRequired`, `ErrRevokedAfterUncertain`, `ErrRecipientMissing`, `ErrSourceUnavailable`), satisfying `jobs.ReasonError` structurally without importing `internal/platform/jobs`.
* [resend](resend/): Resend HTTPS `POST /emails` transport on standard `net/http` with `Proxy: nil` (ignoring proxy environment variables), verified TLS 1.2+ (system roots when `CAFile` is omitted, explicit PEM roots via [tlsroots](../tlsroots/roots.go) when set), strict HTTPS `BaseURL` port validation, single-line API key loading via [secretfile](../secretfile/secret.go), explicit non-secret `AccountID` for `DedupeScope()`, disabled redirects via `http.ErrUseLastResponse`, non-empty POST bodies with `httpReq.GetBody = nil` (blocking `net/http` hidden retries on reused HTTP/1.1 connections when `Idempotency-Key` is present), monotonic pre-send vs uncertain error classification, `CloseIdleConnections()` for graceful shutdown without interrupting in-flight sends, explicit `User-Agent`, `Idempotency-Key`, `X-Entity-Ref-ID`, tags and a 22-hour safe replay budget inside Resend's 24-hour key retention, plus operator-only `Retrieve` and `VerifyDelivery` helpers for `GET /emails/{id}`.
* [resendworker](resendworker/): shared local Resend worker assembly (`Config`, `Local{CheckAccess, PrepareTx}` with `Main`, `RunWithConfig` and `Run`). Reuses [jobs.MainWith](../jobs/command.go) for `-f` YAML loading, telemetry, pool ownership and shutdown; checks source and delivery grants before processing; constructs the Resend client, defers `CloseIdleConnections()` after worker drain or startup failure and registers the `mail` queue with worker stop budgets. Applications that compose a custom `jobs.Registry` or remote `Prepare` continue using [worker](worker/) directly. Keeping this assembly above `internal/platform/jobs` preserves the producer boundary and keeps `enqueue`, `worker`, `resend` and `recover` free of `go-zero/core/proc`.
* [recover](recover/) (`mailrecover`): audited operator recovery (`Inspect`, `Run`, `CheckAccess`, `MainWith` and [schema.sql](recover/schema.sql)) enforcing the delivery/River decision matrix, `mail_deliveries → river_job` lock order, idempotent `decision_id` replay after `ErrOutcomeUnknown`, provider tag verification (closing idle verification sockets in [resendcmd](recover/resendcmd/command.go) and keeping aborted `GET` lookups `ErrUnavailable`) and single-reissue uniqueness without linking `go-zero/core/proc`.

## Provider boundary

Replace the provider by implementing `mailworker.Transport`:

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

`Prepare` constructs and hashes the exact outbound payload (including transport-level defaults such as `From` and fallback `ReplyTo`) so `Tx 1` and the HTTP call cannot diverge. Set `IdempotencyWindow()` to `0` (and `DedupeScope()` to `""`) for transports without provider-side idempotency keys (such as Yandex Cloud Postbox `SendEmail` or SMTP). The shared worker rejects positive windows without a non-empty `DedupeScope()` at startup and automatically escalates lost replies to `needs_reconciliation` without modifying business rules or SQL.

For a known failure, return a `*mailworker.SendError` from `Outbound.Send`, for example `&mailworker.SendError{Kind: mailworker.OutcomeRateLimited}`. The worker derives the [reason](worker/errors.go) from `Kind` even when the error is wrapped. It uses that same reason for the delivery and the River attempt. Unknown kinds and unclassified send errors default to `mail_unconfirmed`. Use a rejection or pre-acceptance refusal only when the provider guarantees it did not accept the message. An earlier uncertain attempt still requires the replay checks above, and a later pre-send or network refusal (`OutcomeUnavailable`) never clears `uncertain_since` or downgrades `status = 'uncertain'` back to `retryable`.

### Resend acceptance and verification

The [client](resend/client.go) rejects API keys containing control characters during setup. It preserves spaces and punctuation after [secretfile](../secretfile/secret.go) removes a single trailing LF or CRLF. The request fingerprint covers the exact `Idempotency-Key` bytes, one zero byte and the JSON body in that order. Keep the existing `encoding/json` serialization for outstanding deliveries. Changing the bytes would block a safe replay.

For POST 200 or 201 and GET 200, the client accepts extra JSON fields but rejects duplicate names, including names inside tags. A Resend ID must fit the [operator approval](recover/approval.go) limit of 256 bytes and identify one URL path segment. It must be nonempty UTF-8 without surrounding whitespace, control characters, spaces, slashes, backslashes, `?` or `#`. The segments `.` and `..` are invalid. GET must return the requested ID. Verification also requires a matching `delivery_id` tag and rejects conflicting tags.

An unusable ID or duplicate field in a POST 200 or 201 reply yields `mail_invalid_reply`. The provider may already have accepted the email. Preserve the original key, scope and hash for replay or reconciliation. If a provider check fails during recovery, the delivery stays unresolved. Retry verification with the provider's actual ID and a clear response before confirming acceptance.

On HTTP 409, only a successfully decoded response named `concurrent_idempotent_requests` allows a retry under the normal replay checks. Other conflicts, including ambiguous or malformed JSON, require reconciliation.

### Replacing Resend with another adapter

When replacing [resend](resend/client.go) with a custom `mailworker.Transport` (and optional operator verification), verify each guarantee on a local HTTPS fixture and against real PostgreSQL before enabling production traffic:

1. **No hidden transport retries on mutating calls:** exercise both fresh and warmed-up reused HTTP/1.1 keep-alive connections and HTTP/2 streams with `Idempotency-Key` and a dropped reply after acceptance. Confirm exactly one `POST` reaches the server (`httpReq.GetBody = nil` on a non-empty body; reject empty bodies before dispatch).
2. **Pre-send vs uncertain classification:** return `OutcomeUnavailable` only when canceled before `http.Client.Do` or when a confirmed dial, DNS or TLS handshake failure occurred with no connection acquired, request body read or write started across the entire call. Never reset dispatch state on `GetConn`, never let a later dial error erase an earlier write, and never infer non-delivery from missing `httptrace` hooks on generic, `EOF` or cancellation errors.
3. **Protocol, proxy, redirect and response bounds:** enforce TLS 1.2+ (reject TLS 1.1, plain HTTP and untrusted roots), set `Proxy: nil` unless an explicit corporate egress proxy is qualified, disable redirects with `http.ErrUseLastResponse` (verify zero requests and zero credentials reach the redirect target), bound timeouts and response sizes, and verify the next independent request succeeds after faults.
4. **Safe error and log boundary:** return only `*mailworker.SendError{Kind: ...}` (or Mail's safe sentinels for `Retrieve`/`VerifyDelivery`). Verify API keys, recipient emails, redirect `Location` URLs and raw provider messages never appear in errors, River `errors`, logs, spans, metrics or `mailrecover` reports.
5. **Scope, request hash and lifecycle:** hash the exact serialized wire request (including transport-level `From` and fallback `ReplyTo`) plus the idempotency key; exclude secrets from `DedupeScope()`; expose `CloseIdleConnections()` for graceful shutdown without interrupting in-flight sends; and if the provider lacks idempotency keys, return `IdempotencyWindow() == 0` and `DedupeScope() == ""`.
6. **Status lookup and crash recovery:** prove aborted `GET` lookups stay `ErrUnavailable` (never confirming or falsely rejecting, and never sending an email) and reject mismatched IDs or conflicting duplicate `delivery_id` tags. Against real PostgreSQL, kill the worker between provider acceptance and `Tx 2`, then verify unchanged replay (two network requests, one accepted email), changed recipient (`mail_conflict`, zero extra requests), revoked or deleted source (`mail_revoked_after_uncertain`, zero extra requests) and a subsequent dial failure after uncertainty (uncertainty preserved).

## Failure classification and operator inspection

| Outcome | Database status | River state | Operator action |
| --- | --- | --- | --- |
| Queued before first `Tx 1` commit | `pending` (`attempt_count = 0`, `uncertain_since IS NULL`, `river_job_id IS NULL`) | `available` / `scheduled` / `retryable` / `discarded` | Fix DB/worker health; if `discarded` before `send_by`, run `mailrecover` `retry`. |
| Active external call or `Tx 2` failure | `dispatching` (`active_attempt_id IS NOT NULL`, `uncertain_since` may be `NULL`) | `running` / `retryable` / `discarded` | Never mutate while `running`. Once `discarded`, treat as uncertain (`retry_idempotent` inside window or reconcile). |
| Accepted (valid ID in `200 OK` or `201 Created`) | `accepted` (`provider_message_id` set) | `completed` | Optional `GET /emails/{id}` with separate operator credential to inspect `last_event`. |
| Revoked or expired before uncertain send | `cancelled` (`uncertain_since IS NULL`) | `completed` | None; terminal local decision (or `reissue` after expiry if authorized). |
| Permanent rejection (`400`/`422`, render error: `mail_rejected`, `mail_render_failed`) | `failed_permanent` | `cancelled` (retained `-1`) | Fix input or template version and run `mailrecover` `reissue` or `dispose`. |
| Transient refusal (`429`, `401`/`403`, pre-send dial/TLS/pre-cancel: `mail_auth_or_domain`, `mail_rate_limited`, `mail_unavailable`) or retryable pre-send refusal (`mail_recipient_missing`, `mail_source_unavailable`) | `retryable` (`uncertain_since IS NULL`; stays `uncertain` if an earlier attempt was uncertain) | `retryable` / `discarded` | Fix API key, domain verification, TLS/network, quota, missing contact or source availability before `send_by`; safe to run `mailrecover` `retry` only while `uncertain_since IS NULL`. |
| Lost reply or crash after `Tx 1` inside window (`mail_unconfirmed`, `mail_invalid_reply`, `mail_concurrent`) | `uncertain` (`uncertain_since` set) | `retryable` / `discarded` | Automatic retry reuses `Idempotency-Key` only while `dedupe_scope`, wire `request_sha256`, `send_by` and window match; if `discarded` inside window, use explicit `retry_idempotent`. |
| Lost reply past window, zero-window transport, scope or payload/sender drift, `409` payload conflict, `422`/expiry/revocation after uncertain send (`mail_conflict`, `mail_reconciliation_required`, `mail_revoked_after_uncertain`) | `needs_reconciliation` | `cancelled` (retained `-1`) | Inspect provider logs under original `dedupe_scope` / `delivery_id`, then run `mailrecover` `confirm_accepted` (with `VerifyDelivery`), `dispose`, or risk-acknowledged `reissue`. |

See [mail recovery](recover/README.md) for the full decision matrix, concurrency/crash guarantees and the open-backlog query excluding closed `dispose`/`reissue` cases.

## Local test evidence vs live provider qualification

Local HTTPS fixtures ([transport_scenarios_test.go](resend/transport_scenarios_test.go), [dispatch_internal_test.go](resend/dispatch_internal_test.go), [mail_http_recovery_test.go](../../../examples/invitations/integration/mail_http_recovery_test.go) and [Booking crash recovery](../../../examples/booking/integration/mail_http_recovery_test.go)) prove client and worker behavior under our control: TLS 1.2+ enforcement, proxy isolation, redirect refusal, bounded reads and timeouts, single-request dispatch on fresh and reused HTTP/1.1 and HTTP/2 connections, monotonic error classification, graceful idle connection cleanup, PostgreSQL/River transitions and process crash recovery.

A local fixture cannot prove a live provider's operational guarantees. Before enabling production mail, the deployment owner separately qualifies against the real provider:

1. Local template appearance in a disposable mailbox (such as Mailpit) with test data.
2. Live provider idempotency semantics: actual key retention duration relative to `IdempotencyWindow()`, whether API key rotation within the same `AccountID` shares the same deduplication scope, `Idempotent-Replayed` and `409` payload-conflict behavior, and `GET /emails/{id}` visibility lag and `delivery_id` tag retention using a separate read-only operator credential.
3. Provider acceptance with a domain-scoped `sending_access` key against Resend's synthetic sinks (`delivered+smoke@resend.dev`, `bounced+smoke@resend.dev`) and status lookup via `GET /emails/{id}`.
4. Receipt at one approved test mailbox, confirming inbox delivery and `SPF`/`DKIM`/`DMARC` pass headers.
