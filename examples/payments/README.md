# Payment reconciliation (P3.4)

[Delivery roadmap](../../docs/roadmap.md#p3-demonstrate-distributed-patterns) · [Saga choreography study](../../docs/patterns/research/saga-choreography.md#a-successful-charge-with-no-answer) · [Request idempotency study](../../docs/patterns/research/request-idempotency.md#when-the-payment-provider-has-already-acted) · [Durable local jobs](../../internal/platform/jobs/README.md) · [Request idempotency](../../internal/platform/idempotency/README.md)

**Promise (Variant A — one logical payment per reservation).** Within `(tenant_id, reservation_id)`, PostgreSQL enforces at most one logical payment for the entire lifetime of the reservation, including `declined` (`app.payments_reservation_unique_idx` with no partial predicate). The API commits the payment intent (`app.payments`), an HTTP replay receipt (`app.request_receipt`) and one River job (`payment_settle_v1`) atomically before returning `202 Accepted` with `Location: /v1/payments/{payment_id}`. Retrying the original `Idempotency-Key` replays the preserved `202` receipt while `GET /v1/payments/{payment_id}` reports live status (`pending`, `processing`, `succeeded`, `declined`, `under_review`). Trying a different card after a definitive decline requires a **new reservation** (`R2`); submitting a new key for the old reservation returns `409 Conflict` (`payenqueue.ErrReservationPaymentExists`) with zero extra database or provider side effects.

The API, enqueue path and provider adapter use [the same currency format](enqueue/enqueue.go) as the database. A code is exactly three uppercase ASCII letters. The product decides which currencies it supports. Never normalize provider evidence. A well-formed charge with a conflicting three-byte currency requires reconciliation, while an absent or wrong-length code makes the reply invalid.

Only the River worker contacts the payment provider to charge, always outside PostgreSQL transactions (`Tx 1 → HTTPS → Tx 2`). After a lost reply, HTTP timeout or process crash, recovery runs read-only status inquiry (`GET /v1/charges?merchant_ref={payment_id}` or `GET /v1/charges/{id}`) before any guarded idempotent `POST` replay. If both `provider_charge_id` and reference lookup are unavailable, automatic execution stops in `needs_reconciliation` without issuing another `POST`. Absence (`not_found`), `processing`, provider outage, timeout and `needs_reconciliation` never authorize releasing the reservation.

Every new payment needs a nonzero `order_id` at both the HTTP and transactional entry points. A missing order on a new request returns 400 and creates no payment, receipt or job. The original owner can still replay a receipt created before order correlation was introduced.

## What to copy, what to replace and what stays test-only

### Standalone Payments

The [standalone adoption test](integration/payment_adoption_test.go) takes `examples/payments` without `events/` or `integration/` into `services/payments`. Copy the platform packages below with their portable tests, the license, Go module files and [PostgreSQL provisioning script](../../deploy/postgres.sql). Rewrite the module and service imports, run `go mod tidy`, verify `go test -mod=readonly -race -count=1 ./...`, then build `./services/payments/cmd/...`. Pass `-f` explicitly to `api`, `worker` and `payment-recover` when running from the renamed product root. No broker or event bindings are required.

| Layer | Path | Product responsibility |
| --- | --- | --- |
| Copy unchanged | `internal/platform/{endpoint,idempotency,jobs,postgres,providerhttp,recovery,runtime,secretfile,telemetry,tlsroots,web}` | Endpoint/TLS guards, shared provider HTTPS transport/single-dispatch helpers, shared pools, `postgres.Write` and commit classification, `202` replay, River worker and `ReasonError` sanitization, allowlist logging and strict recovery config loading |
| Copy and adapt | `enqueue/`, `provider/`, `worker/`, `recover/`, `migrations/00001_river.sql`..`00005_payment_facts_tenant_idx.sql`, `verify.sql`, `cmd/{api,migrate,worker,payment-recover}` | Portable state machine, unconditional reservation uniqueness, `active_attempt_id` fencing, completed post-lag inquiry proof, `dedupe_scope` and `request_sha256` checks, `ErrCommitUnknown` readback and audited operator recovery |
| Replace per provider | `httpprovider/` implementing [provider.Provider](provider/provider.go) | Translate real provider wire format, `Capabilities`, `Idempotency-Key` window, read-only reference lookup and error codes |
| Own in the product | `internal/svc/`, `internal/app/`, `OnSettledTx` callback, auth middleware | Replace the static local `Actor` in `cmd/api/api.yaml` with verified Bearer identity (`internal/platform/identity/bearer`), authorize reservation ownership, derive authoritative `amount_minor`/`currency`/`order_id` server-side and wire `OnSettledTx` to local reservation confirmation/release or [Outbox](../../internal/platform/outbox/README.md) |
| Keep test-only | `../../tests/fixtures/paymenttest/`, `integration/payment_reconciliation_test.go`, `integration/payment_adoption_test.go` | Independent PostgreSQL-backed simulator, fault injection, negative duplicate-charge detection, upgrade boundary tests and standalone module build verification |

Provision with `-v owner=payments -v roles=app,worker`. Set `DATA_ADDRESS`, `DATA_CA_FILE` and `DATA_PASSWORD_FILE` for `payments_migrator` and run the [base migrator](cmd/migrate/main.go) from `services/payments`. Grant `CONNECT` on `payments` to `payments_app` and `payments_worker` after verification.

### Payments with Inventory events

Follow the [complete Saga copy and build recipe](../inventory/README.md#inventory-and-payments-saga) from a fresh directory. Include both services’ `events/` trees, regenerate the shared Payments binding with Buf, and add `event`, `jetstream`, `outbox/{record,relay}` and `inbox/{consume,runner,reconcile,redrive}` under `internal/platform`.

Provision `payments` and `inventory` separately with `-v roles=app,worker` for each owner. Run [Payments events/cmd/migrate](events/cmd/migrate/main.go) as `payments_migrator` from `services/payments` and [Inventory events/cmd/migrate](../inventory/events/cmd/migrate/main.go) as `inventory_migrator` from `services/inventory`. Only these commands select the event SQL and its grant checks. Keep `payments_app` and `payments_worker` on Payments, `inventory_app` and `inventory_worker` on Inventory. The worker roles need their own Outbox and Inbox grants respectively.

Keep `cmd/api`. Use `events/cmd/{worker,payment-recover,relay}` for event delivery and recovery. Supply the [worker](events/cmd/worker/worker.yaml) and [relay](events/cmd/relay/relay.yaml) configurations with `-f`. Give the relay publish access to `payments.outcome.v1` on JetStream stream `PAYMENTS` and give Inventory its own pull consumer `INVENTORY_PAYMENT_OUTCOME`.

Use the same `ProviderName` for dispatch, inquiry and operator verification. The event contract allows at most 64 bytes. The HTTP adapter accepts ASCII identifiers. If an active provider identity exceeds this limit, stop new dispatches and reconcile outstanding charges under the original identity. Verify the provider evidence and resolve any pending facts before switching. Never truncate or silently rename the provider on existing payments.

## Process privileges and boundaries

* **`payments-api` (`payments_app`):** holds no payment provider credentials and never links `provider`, `httpprovider`, `worker`, `recover` or `goose`. Can `SELECT`/`INSERT` `app.request_receipt` and `app.payments` create columns only (no `SELECT` on `payment_token`, no `UPDATE` on `app.payments`). Unrelated lock timeouts (`55P03`) on `app.request_receipt` return `503 Service Unavailable` via shared `postgres.Classify` rather than `409`. Note that `cmd/api/api.yaml` pins a synthetic `TenantID`/`PrincipalID` for local testing only; production services must authenticate callers via Bearer tokens and verify reservation ownership and pricing from product-owned state.
* **`payments-worker` (`payments_worker`):** holds the provider charge/inquiry API key, reads `app.payments`, updates only mutable workflow columns (cannot alter `payment_id`, `tenant_id`, `principal_id`, `reservation_id`, `order_id`, `amount_minor`, `currency`, `pay_by`, `created_at`), inserts terminal facts into `app.payment_facts` and runs River jobs.
* **`payment-recover` (`payments_worker` + read-only `OperatorProvider` key):** runs as an explicit audited one-shot CLI built on `internal/platform/recovery` (`recovery.Main` and `recovery.RunApproved` with `safelog` stderr filtering, never linking `go-zero/core/proc`). Queries `app.payments`, `app.river_job` and `app.payment_recovery`, records immutable decisions in `app.payment_recovery`, executes read-only `GET /v1/charges/{id}` against the provider when `require_provider_check: true` (using a restricted read-only key that cannot `POST /v1/charges`), and atomically updates `app.payments`, `app.river_job` and `app.payment_facts`. Actions `requeue_inquiry` and `retry_pre_dispatch` use [jobs/repair.RetryTx](../../internal/platform/jobs/repair/retry.go) to check `JobRetryTx` postconditions and roll back to a savepoint on failure. [Payments](recover/recover.go) limits `requeue_inquiry` to one read-only inquiry (`max_attempts = attempt + 1`). It never authorizes a `POST` charge, even if the worker runs with `DisableLookupByRef=true`.
* **`payments-migrate` (`payments_migrator`):** runs River and Goose migrations separately from serving binaries.

A reference to a ticket or a report alone cannot finalize a potentially dispatched charge. For either confirmation after dispatch, set `require_provider_check` and supply the provider and charge ID. The operator command verifies the terminal result before opening its write transaction. It then checks the locked payment, provider scope, amount and currency. If lookup is unavailable or still reports processing, keep the payment open for reconciliation. A local operator can record a documented pre-send decline only for a pending or retryable payment with zero dispatches and no charge or uncertainty.

If a definitive refusal such as HTTP 429 exhausts the job, the payment stays `retryable` with a positive dispatch count. Use `retry_pre_dispatch` within the operator budget. After `pay_by` this lets the worker record `expired_before_dispatch` without another POST. This path requires no outstanding uncertainty and no charge ID.

### Recover a charge whose stored ID cannot be used in a URL

An older worker could save an ID such as `chg/1` or `chg\1` from a `processing` reply. A worker encountering that ID stops in `needs_reconciliation`. Keep the reservation on hold. Preserve the stored ID, provider scope and payment ID. Never clear or replace the charge ID to retry the payment.

1. Use `inspect` to obtain the exact stored ID, status and attempt counts. Wait for the worker to stop and check the original provider account.
2. With the read-only operator key, submit `confirm_succeeded` or `confirm_declined` for the stored ID with `require_provider_check: true`. Supply the provider's exact decline code for a decline. For a bounded ID that cannot be used in a path, [VerifyCharge](httpprovider/client.go) uses only `GET /v1/charges?merchant_ref={payment_id}`. It requires a single matching charge and an exact ID match. [Recovery](recover/recover.go) checks the terminal outcome and rechecks the ID on the locked payment before recording the audited fact. A reference match cannot introduce a new unusable ID.
3. If the operator client disables reference lookup, or the result is absent, ambiguous, still processing or inconsistent, leave the payment open. Obtain matching ledger evidence from the original provider before trying confirmation again.

## Schema history and Variant A upgrade boundary

Stop old API processes, workers and recovery commands before changing the schema. Let in-flight calls drain, apply the migrations, run `verify.sql` and start the new binaries only after it succeeds. Old workers cannot supply the tenant required on new facts. The new worker checks for the correlation columns before claiming work. For legacy payments without an order, reconcile the original reservation with its owner before using any outcome for fulfilment or compensation. Never guess an order or replay an external charge to fill missing history.

* `00001_river.sql` is preserved unchanged.
* `00002_payment_reservation_unique.sql` creates `app.payments_reservation_unique_idx` (`UNIQUE (tenant_id, reservation_id)` without a partial predicate) concurrently (`NO TRANSACTION`), leaving historical rows and facts intact. After verifying the release, operators may separately drop the superseded partial index `app.payments_active_reservation_idx`.
* **Automatic upgrade boundary:** `00002_payment_reservation_unique.sql` succeeds automatically only when existing data has at most one payment per `(tenant_id, reservation_id)`. If an already-populated database contains multiple payments for the same `(tenant_id, reservation_id)` (for example, an older declined payment plus a retry on the same reservation), PostgreSQL fails index creation (`23505`) without deleting payments or rewriting `app.payment_facts`, and [verify.sql](verify.sql) returns `false` because it checks `indisunique`, `indisvalid`, `indisready`, `indpred IS NULL` and exact ordered columns `(tenant_id, reservation_id)` on `app.payments`. Operators must reconcile incompatible legacy rows explicitly before re-running.
* `00003_payment_correlation.sql`, `00004_validate_correlation.sql` and `00005_payment_facts_tenant_idx.sql` add optional `order_id` on `app.payments` and `(tenant_id, order_id)` on `app.payment_facts`, enforcing non-null `tenant_id` on all new facts via a `NOT VALID` constraint without modifying historical facts.

## Monolith and microservices wiring

* **Monolith:** `POST /v1/payments` calls `payenqueue.StartTx` inside the same PostgreSQL transaction as `idempotency.SaveTx`. In [worker/worker.go](worker/worker.go) (and [recover/recover.go](recover/recover.go)), `OnSettledTx` runs inside `Tx 2` to confirm or release the matching reservation directly via `stock.ConfirmTx` / `stock.ReleaseTx` (or record a fact in `app.payment_facts`). No broker is required.
* **Microservices (P3.5 saga extension in [`events/`](events/outcome/outcome.go)):** Adopt the `events/` extension alongside the base schema ([00006_outbox.sql](events/migrations/00006_outbox.sql), [events/verify.sql](events/verify.sql), [events/cmd/migrate](events/cmd/migrate/main.go)). Both [events/cmd/worker](events/cmd/worker/main.go) and [events/cmd/payment-recover](events/cmd/payment-recover/main.go) wire the same `outcome.NewOnSettledTx()` callback, which atomically writes `app.payment_facts` and records `payments.outcome.v1` on stream `PAYMENTS` through `outbox.Routes.Record` using `outcome.EventID` as `ce-id` / `Nats-Msg-Id` (never leaking payment tokens). [events/cmd/relay](events/cmd/relay/main.go) publishes to JetStream without provider credentials, while [jobregistry](events/jobregistry/registry.go) registers the sibling River job kind for maintenance on both processes. Inventory consumes `payments.outcome.v1` via [`examples/inventory/events`](../inventory/events/subscriber/subscriber.go).

## Fact handoff for reservations and sagas

For payments created through the current entry points, each [payworker.Outcome](worker/worker.go), `app.payment_facts` row and `payments.outcome.v1` event ([payment_outcome.proto](events/api/events/payments/events/v1/payment_outcome.proto)) carries `(event_id, tenant_id, reservation_id, order_id, payment_id, status, evidence_source)` so Inventory or Saga consumers correlate `tenant_id`, `reservation_id` and `order_id` directly from the fact without reading foreign tables:

* **`succeeded` (`PAYMENT_OUTCOME_STATUS_SUCCEEDED`):** emitted only after provider-verified `succeeded` (direct `POST`, read-only `GET` or audited `confirm_succeeded`). Authorizes confirming `(tenant_id, reservation_id)` (`payment_settled`).
* **`declined` (`PAYMENT_OUTCOME_STATUS_DECLINED`):** emitted only after provider-verified terminal `declined`, a definitive pre-send rejection or audited confirmation with the evidence required above. Because Variant A forbids any second payment on `(tenant_id, reservation_id)`, a `declined` fact permanently closes payment eligibility for that reservation and authorizes releasing `(tenant_id, reservation_id)`. A delayed `declined` fact for `R1` carries `reservation_id = R1` and cannot match a replacement reservation `R2` even when both belong to the same `order_id`.
* **Open states (`pending`, `retryable`, `dispatching`, `reconciling`, `uncertain`, `processing`, `needs_reconciliation`):** no terminal fact or Outbox event is emitted. Keep `(tenant_id, reservation_id)` withheld.

Payments tests verify emitted facts, database invariants and simulator ledger counts. [Inventory Saga checks](../inventory/integration/saga_test.go) exercise the handoff across separate databases, JetStream redelivery and Inventory balances. After a lost provider reply a restarted worker picks up the automatic River retry. The lost acknowledgement check closes a client after the Inventory commit and starts a subscriber to receive the redelivery. [Saga adoption](../../tests/adoption/saga_adoption_test.go) runs the copied migrators, checks runtime permissions and verifies that a subscriber refused a stock grant closes its PostgreSQL and NATS connections before process exit.

## Diagnostics without sensitive data

`app.river_job.args` stores only `{"payment_id":"<uuid>"}`. Raw `Idempotency-Key`, provider keys and payment tokens never appear in logs, `app.request_receipt`, `app.river_job.errors` or `payment-recover` JSON reports; `payment_token` is cleared to `NULL` by database `CHECK` constraints upon finalization (`succeeded` or `declined`).

Inspect unresolved payments safely:

```sql
SELECT p.payment_id, p.tenant_id, p.reservation_id, p.order_id, p.status,
       p.dedupe_scope, p.dispatch_count, p.inquiry_count, p.uncertain_since,
       p.last_dispatched_at, p.last_inquired_at, p.pay_by,
       p.provider_name, p.provider_charge_id, p.last_error_code,
       p.river_job_id, j.state AS job_state, j.attempt AS job_attempt,
       j.max_attempts, j.metadata->>'op_ref' AS op_ref
FROM app.payments p
LEFT JOIN LATERAL (
    SELECT id, state, attempt, max_attempts, metadata
    FROM app.river_job
    WHERE (p.river_job_id IS NOT NULL AND id = p.river_job_id)
       OR (p.river_job_id IS NULL AND kind = 'payment_settle_v1' AND queue = 'payments'
           AND args @> jsonb_build_object('payment_id', p.payment_id::text))
    ORDER BY id DESC LIMIT 1
) j ON true
WHERE p.status NOT IN ('succeeded', 'declined')
ORDER BY p.created_at;
```

## Payment HTTP adapter contract

The [HTTP provider adapter](httpprovider/client.go) enforces transport boundaries before the [worker](worker/worker.go) or [recovery handler](recover/recover.go) decides the next state transition:

* **Provider evidence.** The adapter accepts additional JSON fields and rejects duplicate names, including escaped duplicates. A 400 or 422 POST response needs an unambiguous, nonempty JSON error code before the worker can record a definitive rejection. Empty or plain-text 401, 403 and 429 responses retain their configuration or rate-limit classification. A 409 without a code remains a conflict. A 404 inquiry can have an empty body or a JSON `not_found` code. The adapter retains the original outbound JSON encoding and hashes the payment ID, a zero byte and the exact POST body.
* **Charge identity.** New IDs from a POST or reference lookup must also work in a subsequent lookup by ID. They must be nonempty, at most 256 bytes, free of surrounding whitespace and control characters, and contain none of `/`, `\`, `?` or `#`. The path segments `.` and `..` are invalid. An unusable response ID leaves the payment unresolved without saving that ID.
* **Transport and single-dispatch guards:** uses [providerhttp](../../internal/platform/providerhttp/README.md) (`ParseHTTPSBaseURL`, `NewClient`, `DoNonEmpty`, `ReadLimit`) over standard `net/http` to enforce `https://` with valid host and port syntax, disable environment proxies (`Proxy: nil`), enforce TLS 1.2 or newer over HTTP/1.1 and HTTP/2, disable automatic redirects (`http.ErrUseLastResponse`) so `Authorization` and `payment_token` never reach a redirect target, cap response reads at the adapter's `32 KiB` budget while always closing `resp.Body`, and clear `GetBody = nil` on non-empty `POST /v1/charges` requests so `net/http.Transport` never issues a hidden retry after a dropped reused keep-alive reply. The adapter still rejects control characters in API keys and request headers (`Idempotency-Key`, `X-Attempt-Id`), validates `dedupe_scope` bounds and owns `CloseIdleConnections()` on shutdown or after operator verification.
* **Fact-based pre-send vs unconfirmed errors:** `sendCharge` maps `providerhttp.ErrPreSend` to `OutcomeUnavailablePreSend` (keeping a fresh payment `retryable` without unnecessary manual escalation) only when the caller context is already done before `http.Client.Do` or when a single connection-acquisition attempt (`GetConn == 1`) fails positively during TCP dial, DNS resolution or TLS handshake with zero TLS completion, connection acquisition (`GotConn`), body read or write progress (excluding context cancellation or deadline expiry during a handshake). Any failure after connection acquisition, TLS completion, body read, multiple connection-acquisition attempts, timeout, redirect, oversized reply or lost response fails closed to `OutcomeUnconfirmed` (`uncertain`, then read-only inquiry). Absence of `httptrace` callbacks never proves non-dispatch, and a later dial error cannot erase a prior attempt.
* **Five-way `Inquire` classification:** separates confirmed terminal results (`succeeded`, `declined`), temporarily absent records (`Found: false` on `404` or `{"charges":[]}`), in-progress charges (`processing`), unavailable inquiries (lost `GET` reply after reaching the provider, read timeout, `3xx`, `401`/`403`, `429`, `5xx`), and inconsistent evidence (malformed or path-traversal `provider_charge_id` rejected before dialing, mismatched `provider_charge_id` or `merchant_ref`, duplicate charges, malformed or non-uppercase currency, contradictory `decline_code` on `succeeded`/`processing`, missing `charges` key, malformed JSON or oversized reply). A lost `GET` reply returns `OutcomeInquiryUnavailable` and never proves absence of a charge; `worker` and `recover` also match `amount_minor`, `currency` and `dedupe_scope` against PostgreSQL before emitting a terminal fact.
* **Sanitized errors and telemetry:** adapter errors return static domain reason codes without raw provider bodies, redirect `Location` targets, API keys, `payment_token` values or private transport messages, and `Client` redacts its fields in `fmt` and `slog` output.

The [reconciliation suite](integration/payment_reconciliation_test.go) checks `X-Attempt-Id` against the active PostgreSQL attempt after the simulator commits and before killing the worker. It counts provider POSTs, inquiries and debits separately across restart. It also checks missing facts during invalid responses, recovery by reference and operator confirmation of a stored legacy ID.

## Simulator guarantees requiring live provider verification

Local tests exercise a disposable PostgreSQL-backed HTTPS simulator with synthetic data only. Before enabling a real payment gateway, separately verify:

1. Actual `Idempotency-Key` retention window, post-expiry behavior, concurrent-key serialization, key-rotation scope and `500`/timeout caching semantics.
2. Availability, consistency, read-after-write lag and error status codes (`404` vs empty list) of read-only lookup by `merchant_ref` and by `provider_charge_id`.
3. Account, sandbox/live, regional and endpoint-path scoping of keys and `merchant_ref` uniqueness, plus TLS/HTTP/2 and redirect behavior behind the provider's edge.
4. Asynchronous flows (3DS/SCA, auth/capture, webhooks, late reversals and chargebacks), PCI-DSS tokenization boundaries and live rate limits.

## Verify locally

From the repository root:

```sh
just tools
export PATH="$PWD/.tools/bin:$PATH" GOENV=off GOFLAGS='' GOWORK=off GOTOOLCHAIN=local
go test -race -count=1 ./examples/payments/...
python3 -IB dev/check_no_skip.py -- go test -race -count=1 -tags=integration ./examples/payments/integration
python3 -IB dev/check_no_skip.py -- go test -race -count=1 -tags=integration -run '^TestInventoryPaymentsSagaAdoption$' ./tests/adoption
```
