# Payment reconciliation (P3.4)

[Delivery roadmap](../../docs/roadmap.md#p3-demonstrate-distributed-patterns) · [Saga choreography study](../../docs/patterns/research/saga-choreography.md#a-successful-charge-with-no-answer) · [Request idempotency study](../../docs/patterns/research/request-idempotency.md#when-the-payment-provider-has-already-acted) · [Durable local jobs](../../internal/platform/jobs/README.md) · [Request idempotency](../../internal/platform/idempotency/README.md)

**Promise.** The API commits a durable payment intent (`app.payments`), an HTTP replay receipt (`app.request_receipt`) and one River job (`payment_settle_v1`) atomically before returning `202 Accepted` with `Location: /v1/payments/{payment_id}`. The API holds no payment provider credentials and never links the provider transport. Only the River worker contacts the payment provider, always outside PostgreSQL transactions (`Tx 1 → HTTPS → Tx 2`). After a lost reply, timeout or process crash, recovery runs read-only status inquiry (`GET /v1/charges?merchant_ref={payment_id}`) before any guarded idempotent `POST` replay. Absence (`not_found`), `processing`, provider outage and `needs_reconciliation` never release the reservation.

## What to copy, what to replace and what stays test-only

| Layer | Path | Product responsibility |
| --- | --- | --- |
| Copy unchanged | `internal/platform/{postgres,idempotency,jobs,runtime,web,telemetry,recovery}` (plus `outbox`, `inbox`, `event` for microservices) | Shared pools, commit classification, `202` replay, River worker and `ReasonError` sanitization, allowlist logging and strict recovery config loading |
| Copy and adapt | `enqueue/`, `provider/`, `worker/`, `recover/`, `migrations/00001_river.sql`, `verify.sql`, `cmd/{api,migrate,worker,payment-recover}` | Portable state machine, `active_attempt_id` fencing, `dedupe_scope` and `request_sha256` checks, `ErrCommitUnknown` readback and audited operator recovery |
| Replace per provider | `httpprovider/` implementing [provider.Provider](provider/provider.go) | Translate real provider wire format, `Capabilities`, `Idempotency-Key` window, read-only reference lookup and error codes |
| Own in the product | `internal/svc/`, `internal/app/`, `OnSettledTx` callback, auth middleware | Derive `Actor` from verified Bearer credentials (`internal/platform/identity/bearer`), validate reservation ownership/pricing, wire `OnSettledTx` to local reservation confirmation/release or [Outbox](../../internal/platform/outbox/README.md) |
| Keep test-only | `../../tests/fixtures/paymenttest/`, `integration/payment_reconciliation_test.go` | Independent PostgreSQL-backed simulator, fault injection and negative duplicate-charge detection |

## Monolith and microservices wiring

* **Monolith:** `POST /v1/payments` calls `payenqueue.StartTx` inside the same PostgreSQL transaction as `idempotency.SaveTx`. In [worker/worker.go](worker/worker.go), `OnSettledTx` runs inside `Tx 2` to confirm or release the matching reservation (or record a fact in `app.payment_facts`). No broker is required.
* **Microservices:** An [Inbox](../../internal/platform/inbox/README.md) consumer calls `payenqueue.StartTx` inside `inbox.ApplyTx` upon receiving `inventory.stock_reserved.v1`, and `OnSettledTx` records `payments.secured.v1` or `payments.declined.v1` through `outbox.Routes.Record` using `outcome.EventID` as `ce-id` / `Nats-Msg-Id`. The worker, SQL invariants and operator recovery remain identical.

## Fact handoff for reservations and sagas

* **`succeeded` (`PaymentSecured`):** emitted only after provider-verified `succeeded` (direct `POST`, read-only `GET`, or audited `confirm_succeeded`). Authorizes confirming `reservation_id`.
* **`declined` (`PaymentDeclined`):** emitted only after provider-verified terminal `declined`, confirmed pre-send rejection (`uncertain_since IS NULL`), or audited `confirm_declined`. Authorizes releasing `reservation_id`.
* **Open states (`pending`, `retryable`, `dispatching`, `reconciling`, `uncertain`, `processing`, `needs_reconciliation`):** no terminal fact is emitted. Keep `reservation_id` withheld.

## Diagnostics without sensitive data

`app.river_job.args` stores only `{"payment_id":"<uuid>"}`. Raw `Idempotency-Key`, provider keys and payment tokens never appear in logs, `app.river_job.errors` or `payment-recover` JSON reports; `payment_token` is cleared to `NULL` by database `CHECK` constraints upon finalization (`succeeded` or `declined`).

Inspect unresolved payments safely:

```sql
SELECT p.payment_id, p.reservation_id, p.status, p.dedupe_scope,
       p.dispatch_count, p.inquiry_count, p.uncertain_since,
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

## Simulator guarantees requiring live provider verification

Local tests exercise a disposable PostgreSQL-backed HTTPS simulator with synthetic data only. Before enabling a real payment gateway, separately verify:

1. Actual `Idempotency-Key` retention window, post-expiry behavior, concurrent-key serialization and `500` caching semantics.
2. Availability, consistency and indexing lag of read-only lookup by `merchant_ref`.
3. Account, sandbox/live and regional scoping of keys and `merchant_ref` uniqueness.
4. Asynchronous flows (3DS/SCA, auth/capture, webhooks, late reversals and chargebacks), PCI-DSS tokenization boundaries and live rate limits.

## Verify locally

From the repository root:

```sh
go test -race -count=1 ./examples/payments/...
go test -race -count=1 -tags=integration ./examples/payments/integration
```
