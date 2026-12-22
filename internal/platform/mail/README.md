# Transactional mail delivery

[Catalog](../README.md) · [Durable local jobs](../jobs/README.md) · [Invitations local job](../../../examples/invitations/jobs/README.md) · [Invitations event mail](../../../examples/invitations/events/mail/README.md) · [Booking example](../../../examples/booking/jobs/README.md)

**Promise.** One winning business write or Inbox receipt records at most one logical mail obligation in `app.mail_deliveries` and one `mail_send_v1` River job in the `mail` queue. The API never performs network calls inside its PostgreSQL transaction and never links the mail transport or templates. Before the first external call, the worker records a non-secret `dedupe_scope` (provider, normalized endpoint and account identifier—never secrets, so API key rotation inside the same account preserves scope) and the SHA-256 fingerprint (`request_sha256`) of the actual wire request including `From` and effective `ReplyTo`. Within a provider's verified idempotency window, retries after a lost reply reuse the original `Idempotency-Key` (`delivery_id`) only when `dedupe_scope`, `request_sha256`, `send_by` and the idempotency window all hold at the exact database transition into `dispatching`. Otherwise—or on a provider without idempotency keys—the worker halts in `needs_reconciliation` before any network call.

## Package layout

* [enqueue](enqueue/) (`mailenqueue`) provides `Spec`, `Args`, `RecordTx`, `AccessSQL` and [schema.sql](enqueue/schema.sql). Use [enqueue.NewInserter](../jobs/enqueue/client.go) in both API and Inbox producers. Its insert middleware attaches `traceparent` and `op_ref` once. The mail producer has no provider dependencies.
* [template](template/) (`mailtemplate`): versioned `text/template` and `html/template` sets with `missingkey=error`, HTML escaping, CRLF subject rejection and body size caps. Treat shipped versions as immutable; add a new version instead of editing an active one in place.
* [worker](worker/) (`mailworker`): River worker running preflight (non-locking read to skip terminal/expired rows) → `Prepare(ctx, Delivery)` + `Transport.Prepare` **outside any SQL transaction** (bounded by `PrepareTimeout`, default `1500ms`, with `PrepareTimeout + SendTimeout <= 8500ms`) → short `Tx 1` (row lock, `dedupe_scope` and wire `request_sha256` verification, decision-time `clock_timestamp()` check on `send_by` and idempotency window, `active_attempt_id`) → outbound `Outbound.Send` outside SQL → `Tx 2` (`active_attempt_id` fencing, outcome persistence and `river.JobCompleteTx`). Continues an active River attempt span when present in `ctx`. Local monolith workers read their database view inside `Prepare`, while event-driven mail services fetch current recipient and revocation state from the owner over `ServiceOnly` mTLS without holding a database transaction open.
* [resend](resend/): Resend HTTPS `POST /emails` transport on standard `net/http` with verified TLS, explicit non-secret `AccountID` for `DedupeScope()`, disabled redirects, `httpReq.GetBody = nil`, explicit `User-Agent`, `Idempotency-Key`, `X-Entity-Ref-ID`, tags and a 22-hour safe replay budget inside Resend's 24-hour key retention, plus an operator-only `Retrieve` helper for `GET /emails/{id}`.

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

## Failure classification and operator inspection

| Outcome | Database status | River state | Operator action |
| --- | --- | --- | --- |
| Accepted (`200 OK`) | `accepted` (`provider_message_id` set) | `completed` | Optional `GET /emails/{id}` with separate operator credential to inspect `last_event`. |
| Revoked or expired before uncertain send | `cancelled` (`uncertain_since IS NULL`) | `completed` | None; terminal local decision. |
| Permanent rejection (`400`/`422`, render error) | `failed_permanent` | `cancelled` (retained `-1`) | Fix input or template version and create a new authorized obligation if needed. |
| Transient refusal (`429`, `401`/`403`, dial error) or retryable pre-send refusal (`mail_recipient_missing`, `mail_source_unavailable`) | `retryable` (`uncertain_since IS NULL`) | `retryable` / `discarded` | Fix API key, domain verification, quota, missing contact or owner RPC availability before `send_by`; safe to run `JobRetryTx` after repair. |
| Lost reply or crash after `Tx 1` inside window | `uncertain` (`uncertain_since` set) | `retryable` | Automatic retry reuses `Idempotency-Key` only while `dedupe_scope`, wire `request_sha256`, `send_by` and the window match. |
| Lost reply past window, zero-window transport, scope or payload/sender drift, `409` payload conflict, `422`/expiry/revocation after uncertain send | `needs_reconciliation` | `cancelled` (retained `-1`) | Inspect provider logs under `delivery_id` / `(to, subject)` before recording an accepted ID or authorizing a new send. |

Inspect unresolved mail without exporting recipient addresses or credentials:

```sql
SELECT delivery_id, source_kind, source_id, status, dedupe_scope, attempt_count,
       uncertain_since, last_error_code, provider_name, provider_message_id
FROM app.mail_deliveries
WHERE status NOT IN ('accepted', 'cancelled')
ORDER BY created_at;
```

## Live provider qualification

Automated tests verify template rendering and the full Resend HTTP protocol against a local HTTPS fixture. Before enabling production mail, the deployment owner separately verifies:

1. Local template appearance in a disposable mailbox (such as Mailpit) with test data.
2. Provider acceptance with a domain-scoped `sending_access` key against Resend's synthetic sinks (`delivered+smoke@resend.dev`, `bounced+smoke@resend.dev`) and status lookup via `GET /emails/{id}` using a separate operator key.
3. Receipt at one approved test mailbox, confirming inbox delivery and `SPF`/`DKIM`/`DMARC` pass headers.
