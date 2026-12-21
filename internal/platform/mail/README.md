# Transactional mail delivery

[Catalog](../README.md) · [Durable local jobs](../jobs/README.md) · [Invitations example](../../../examples/invitations/jobs/README.md) · [Booking example](../../../examples/booking/jobs/README.md)

**Promise.** One winning business write or Inbox receipt records at most one logical mail obligation in `app.mail_deliveries` and one `mail_send_v1` River job in the `mail` queue. The API never performs network calls inside its PostgreSQL transaction and never links the mail transport or templates. Within a provider's verified idempotency window, retries after a lost reply reuse the original `Idempotency-Key` (`delivery_id`) and verify payload stability (`request_sha256`). Outside that window—or on a provider without idempotency keys—the worker halts in `needs_reconciliation` rather than sending a blind duplicate.

## Package layout

* [enqueue](enqueue/) (`mailenqueue`): `Spec`, `Args`, `RecordTx`, `AccessSQL` and [schema.sql](enqueue/schema.sql). Copy into API or Inbox producers. Imports neither `net/http` nor provider packages.
* [template](template/) (`mailtemplate`): versioned `text/template` and `html/template` sets with `missingkey=error`, HTML escaping, CRLF subject rejection and body size caps. Treat shipped versions as immutable; add a new version instead of editing an active one in place.
* [worker](worker/) (`mailworker`): River worker running `Tx 1` (row lock, deadline, service eligibility view, template render, `request_sha256` drift check, `active_attempt_id`) → outbound `Transport.Send` outside SQL → `Tx 2` (`active_attempt_id` fencing, outcome persistence and `river.JobCompleteTx`).
* [resend](resend/): Resend HTTPS `POST /emails` transport on standard `net/http` with verified TLS, disabled redirects, explicit `User-Agent`, `Idempotency-Key`, `X-Entity-Ref-ID`, tags and a 22-hour safe replay budget inside Resend's 24-hour key retention, plus an operator-only `Retrieve` helper for `GET /emails/{id}`.

## Provider boundary

Replace the provider by implementing `mailworker.Transport`:

```go
type Transport interface {
	Send(ctx context.Context, req ProviderRequest) (SendResult, error)
	IdempotencyWindow() time.Duration
}
```

Set `IdempotencyWindow()` to `0` for transports without provider-side idempotency keys (such as Yandex Cloud Postbox `SendEmail` or SMTP). The shared worker automatically escalates lost replies to `needs_reconciliation` without modifying business rules or SQL.

## Failure classification and operator inspection

| Outcome | Database status | River state | Operator action |
| --- | --- | --- | --- |
| Accepted (`200 OK`) | `accepted` (`provider_message_id` set) | `completed` | Optional `GET /emails/{id}` with separate operator credential to inspect `last_event`. |
| Revoked or expired before uncertain send | `cancelled` (`uncertain_since IS NULL`) | `completed` | None; terminal local decision. |
| Permanent rejection (`400`/`422`, render error) | `failed_permanent` | `cancelled` (retained `-1`) | Fix input or template version and create a new authorized obligation if needed. |
| Transient refusal (`429`, `401`/`403`, dial error) | `retryable` (`uncertain_since IS NULL`) | `retryable` / `discarded` | Fix API key, domain verification or quota; safe to run `JobRetryTx` after repair. |
| Lost reply or crash after `Tx 1` inside window | `uncertain` (`uncertain_since` set) | `retryable` | Automatic retry reuses `Idempotency-Key` and `request_sha256`. |
| Lost reply past window, zero-window transport, drift, `409` payload conflict, or revocation after uncertain send | `needs_reconciliation` | `cancelled` (retained `-1`) | Inspect provider logs under `delivery_id` / `(to, subject)` before recording an accepted ID or authorizing a new send. |

Inspect unresolved mail without exporting recipient addresses or credentials:

```sql
SELECT delivery_id, source_kind, source_id, status, attempt_count,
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
