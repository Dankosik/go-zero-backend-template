# Payment reconciliation (P3.4)

[Roadmap](../../docs/roadmap.md#p3-demonstrate-distributed-patterns) · [Saga study](../../docs/patterns/research/saga-choreography.md#a-successful-charge-with-no-answer) · [Idempotency study](../../docs/patterns/research/request-idempotency.md#when-the-payment-provider-has-already-acted) · [Durable jobs](../../internal/platform/jobs/README.md) · [Idempotency](../../internal/platform/idempotency/README.md)

**Variant A (one logical payment per reservation):** unconditional `app.payments_reservation_unique_idx` enforces <=1 payment per `(tenant_id, reservation_id)` for life, including `declined`.

* **API:** `POST /v1/payments` atomically commits `app.payments`, `app.request_receipt`, and River job `payment_settle_v1` -> `202 Accepted` + `Location: /v1/payments/{payment_id}` (retrying `Idempotency-Key` replays `202`). `GET /v1/payments/{payment_id}` reports `pending`, `processing`, `succeeded`, `declined`, or `under_review`. Retrying after decline needs a **new reservation** (`R2`); a new key on the old reservation returns `409 Conflict` (`payenqueue.ErrReservationPaymentExists`) with zero side effects.
* **Currency & `order_id`:** [`enqueue/enqueue.go`](enqueue/enqueue.go), API, and adapter require exact 3-byte uppercase ASCII currency (matching DB; never normalize provider evidence — conflicting 3-byte code triggers reconciliation, absent/wrong-length invalidates reply). New payments require nonzero `order_id` at HTTP and transactional entry points (missing -> `400`, zero writes; original owners can still replay pre-correlation receipts).
* **Worker:** only the River worker contacts the provider, always outside DB transactions (`Tx 1 → HTTPS → Tx 2`). After lost reply, timeout, or crash, recovery runs read-only inquiry (`GET /v1/charges?merchant_ref={payment_id}` or `GET /v1/charges/{id}`) before any guarded idempotent `POST`; if both `provider_charge_id` and reference lookup are unavailable, stops in `needs_reconciliation` without another `POST`. `not_found`, `processing`, outage, timeout, and `needs_reconciliation` never authorize release.

## Copy, replace, and test-only scope

### Standalone Payments

Follow the [copy workflow](../../docs/development/README.md#use-a-pattern-in-a-product) and [shared rules](../README.md#shared-rules-for-all-examples) ([`payment_adoption_test.go`](integration/payment_adoption_test.go)): copy `examples/payments` (without `events/` or `integration/`) into `services/payments` with `LICENSE`, `go.mod`, `go.sum`, and [`deploy/postgres.sql`](../../deploy/postgres.sql); rewrite imports, tidy/test, build `./services/payments/cmd/...`, pass `-f`. No broker needed.

| Layer | Path | Responsibility |
| --- | --- | --- |
| Copy unchanged | `internal/platform/{endpoint,idempotency,jobs,postgres,providerhttp,recovery,runtime,secretfile,telemetry,tlsroots,web}` | TLS/endpoint guards, [`providerhttp`](../../internal/platform/providerhttp/README.md), pools/`postgres.Write`, `202` replay, River/`ReasonError`, allowlist logs, recovery CLI. |
| Copy & adapt | `enqueue/`, `provider/`, `worker/`, `recover/`, `migrations/00001_river.sql`..`00005_payment_facts_tenant_idx.sql`, `verify.sql`, `cmd/{api,migrate,worker,payment-recover}` | State machine, unconditional uniqueness, `active_attempt_id` fencing, post-lag inquiry proof, `dedupe_scope`/`request_sha256`, `ErrCommitUnknown` readback, operator recovery. |
| Replace per provider | `httpprovider/` ([`provider.Provider`](provider/provider.go)) | Wire format, `Capabilities`, `Idempotency-Key` window, ref lookup, error codes. |
| Own in product | `internal/svc/`, `internal/app/`, `OnSettledTx`, auth | Replace synthetic `Actor` in `cmd/api/api.yaml` (`TenantID`/`PrincipalID`) with [`identity/bearer`](../../internal/platform/identity/bearer/), authorize hold ownership, derive `amount_minor`/`currency`/`order_id` server-side, wire `OnSettledTx` to local stock or [Outbox](../../internal/platform/outbox/README.md). |
| Test-only | `../../tests/fixtures/paymenttest/`, `integration/payment_{reconciliation,adoption}_test.go` | PG simulator, fault injection, duplicate-charge checks, upgrade & adoption tests. |

Provision via `-v owner=payments -v roles=app,worker`, run [`cmd/migrate`](cmd/migrate/main.go) from `services/payments` as `payments_migrator`, then grant `CONNECT` on `payments` to `payments_app` and `payments_worker`.

### Payments with Inventory events

Use [Inventory and Payments Saga](../inventory/README.md#inventory-and-payments-saga) for two-service copy, Buf codegen, dual-DB provisioning, and JetStream (`PAYMENTS` / `INVENTORY_PAYMENT_OUTCOME`). Payments deltas:

* **Binaries:** keep `cmd/api`; run `events/cmd/{worker,payment-recover,relay}` with `-f` ([`worker.yaml`](events/cmd/worker/worker.yaml), [`relay.yaml`](events/cmd/relay/relay.yaml)); only [`events/cmd/migrate`](events/cmd/migrate/main.go) applies event SQL/Outbox grants.
* **`ProviderName` (<= 64B):** one ASCII ID across dispatch, inquiry, recovery. If an active identity exceeds 64B, stop new dispatches, reconcile outstanding charges under the original ID, verify evidence, and resolve pending facts before switching — never truncate or silently rename existing rows.

## Process privileges and boundaries

| Process (`role`) | Credentials & link limits | Permissions & runtime rules |
| --- | --- | --- |
| `payments-api` (`payments_app`) | No provider creds; excludes `provider`, `httpprovider`, `worker`, `recover`, `goose`. | `SELECT`/`INSERT` `app.request_receipt` and `app.payments` create cols only (no `SELECT payment_token`, no `UPDATE app.payments`). Lock timeouts (`55P03`) on `request_receipt` -> `503` via `postgres.Classify` (not `409`). |
| `payments-worker` (`payments_worker`) | Charge/inquiry API key. | Reads `app.payments`, updates mutable cols only (immutable: `payment_id`, `tenant_id`, `principal_id`, `reservation_id`, `order_id`, `amount_minor`, `currency`, `pay_by`, `created_at`), inserts `app.payment_facts`, runs River. |
| `payment-recover` (`payments_worker`) | Read-only `OperatorProvider` key (no `POST /v1/charges`); `recovery.{Main,RunApproved}` + `safelog` stderr; excludes `go-zero/core/proc`. | Audited CLI on `payments`, `river_job`, `payment_recovery`; writes immutable `app.payment_recovery`; calls `GET /v1/charges/{id}` when `require_provider_check: true`; atomically updates `payments`, `river_job`, `payment_facts`. `requeue_inquiry`/`retry_pre_dispatch` use [`jobs/repair.RetryTx`](../../internal/platform/jobs/repair/retry.go) (checks `JobRetryTx` postconditions, savepoint rollback). [`recover.go`](recover/recover.go) caps `requeue_inquiry` at `max_attempts = attempt + 1`, never authorizing `POST` even with `DisableLookupByRef=true`. |
| `payments-migrate` (`payments_migrator`) | Migrator creds only. | Runs River + Goose outside serving binaries. |

* **Confirmation proof:** tickets/reports never finalize dispatched charges; require `require_provider_check: true` + provider + charge ID. CLI verifies terminal outcome before opening write tx, then checks locked payment, scope, amount, and currency (leaves open if unavailable/`processing`). Pre-send local decline requires `pending`/`retryable`, zero dispatches, no charge/uncertainty.
* **Exhausted refusal:** after definitive refusal (e.g. `429`) exhausts River, payment stays `retryable` with `dispatch_count > 0`; use `retry_pre_dispatch` within operator budget (post-`pay_by` records `expired_before_dispatch` without `POST`; requires no uncertainty/charge ID).

### Recover a charge whose stored ID cannot be used in a URL

A legacy worker could save `chg/1` or `chg\1` from `processing`, halting in `needs_reconciliation`. Keep hold, preserve stored ID/scope/payment ID, never clear or replace ID:

1. Run `inspect` for stored ID, status, counts; wait for worker to stop; check original provider account.
2. With read-only operator key, submit `confirm_succeeded` or `confirm_declined` (exact provider decline code) + `require_provider_check: true`. For bounded non-path-safe IDs, [`VerifyCharge`](httpprovider/client.go) uses only `GET /v1/charges?merchant_ref={payment_id}` (1 matching charge + exact ID match); [`recover.go`](recover/recover.go) rechecks locked ID (ref lookup cannot introduce a new unusable ID).
3. If ref lookup is disabled or result is absent, ambiguous, `processing`, or inconsistent, leave open until ledger evidence matches.

## Schema history and Variant A upgrade boundary

Stop old API/workers/recovery, drain calls, migrate, run `verify.sql`, and start new binaries only after success (old workers omit required `tenant_id` on new facts; new workers check correlation cols before claiming). Reconcile legacy rows lacking `order_id` with reservation owner before fulfilment/compensation — never guess an order or replay a charge.

| Migration | Change & boundary |
| --- | --- |
| `00001_river.sql` | Unchanged base schema. |
| `00002_payment_reservation_unique.sql` | Concurrent (`NO TRANSACTION`) unconditional `UNIQUE (tenant_id, reservation_id)` preserving rows/facts (drop superseded `app.payments_active_reservation_idx` separately). Fails with `23505` (no deletes/fact rewrites) if any `(tenant_id, reservation_id)` has >1 row; [`verify.sql`](verify.sql) returns `false` checking `indisunique`, `indisvalid`, `indisready`, `indpred IS NULL`, and ordered `(tenant_id, reservation_id)`. Reconcile duplicates first. |
| `00003`..`00005` (`correlation`, `validate_correlation`, `payment_facts_tenant_idx`) | Optional `order_id` on `app.payments`, `(tenant_id, order_id)` on `app.payment_facts`, `NOT VALID` non-null `tenant_id` check on new facts without altering history. |
| [`00006_outbox.sql`](events/migrations/00006_outbox.sql) | Outbox schema + [`events/verify.sql`](events/verify.sql). |

## Monolith and microservices wiring

* **Monolith:** `POST /v1/payments` runs `payenqueue.StartTx` + `idempotency.SaveTx` in one tx. In [`worker.go`](worker/worker.go) and [`recover.go`](recover/recover.go), `OnSettledTx` runs in `Tx 2` calling `stock.ConfirmTx`/`ReleaseTx` (or writing `app.payment_facts`).
* **Microservices (P3.5 [`events/`](events/outcome/outcome.go)):** [`events/cmd/worker`](events/cmd/worker/main.go) and [`events/cmd/payment-recover`](events/cmd/payment-recover/main.go) wire `outcome.NewOnSettledTx()`, atomically writing `app.payment_facts` and recording `payments.outcome.v1` on `PAYMENTS` via `outbox.Routes.Record` (`outcome.EventID` as `ce-id`/`Nats-Msg-Id`, zero tokens). [`events/cmd/relay`](events/cmd/relay/main.go) publishes without provider creds; [`jobregistry`](events/jobregistry/registry.go) registers sibling River maintenance jobs on both processes. Inventory consumes via [`examples/inventory/events`](../inventory/events/subscriber/subscriber.go).

## Fact handoff for reservations and sagas

[`payworker.Outcome`](worker/worker.go), `app.payment_facts`, and [`payment_outcome.proto`](events/api/events/payments/events/v1/payment_outcome.proto) carry `(event_id, tenant_id, reservation_id, order_id, payment_id, status, evidence_source)` — zero cross-service DB reads.

| State | Rule |
| --- | --- |
| `succeeded` (`PAYMENT_OUTCOME_STATUS_SUCCEEDED`) | Only after provider-verified `succeeded` (`POST`, `GET`, or audited `confirm_succeeded`) -> `Confirm` (`payment_settled`). |
| `declined` (`PAYMENT_OUTCOME_STATUS_DECLINED`) | Only after provider-verified terminal `declined`, definitive pre-send rejection, or audited confirmation -> permanently closes Variant A on `(tenant_id, reservation_id)` and authorizes `Release`; delayed `declined` for `R1` cannot match `R2` under the same `order_id`. |
| Open (`pending`, `retryable`, `dispatching`, `reconciling`, `uncertain`, `processing`, `needs_reconciliation`) | Emits nothing; keep hold. |

## Diagnostics without sensitive data

`app.river_job.args` stores only `{"payment_id":"<uuid>"}`. Raw `Idempotency-Key`, provider keys, and tokens never appear in logs, `app.request_receipt`, `app.river_job.errors`, or `payment-recover` JSON; `CHECK` constraints clear `payment_token` to `NULL` on finalization (`succeeded`/`declined`).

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

[`httpprovider/client.go`](httpprovider/client.go) delegates HTTPS/TLS transport, redirect blocking, single-dispatch `GetBody = nil`, `ErrPreSend`/`ErrUnconfirmed` tracing, and bounded reads to [`providerhttp`](../../internal/platform/providerhttp/README.md). Payments-specific rules:

* **Limits & headers:** `32 KiB` response cap; rejects control chars in API keys and `Idempotency-Key`/`X-Attempt-Id`; validates `dedupe_scope`; owns `CloseIdleConnections()` on shutdown / post-check.
* **Evidence & hash:** ignores extra JSON fields; rejects duplicate keys (including escaped). `400`/`422` `POST` needs unambiguous nonempty JSON error code; empty/text `401`/`403`/`429` keep config/rate-limit class; `409` without code stays conflict; `404` inquiry accepts empty body or `not_found`. Hashes `payment_id || 0x00 || exact POST body`.
* **Charge ID grammar:** nonempty, `<= 256`B, no surrounding whitespace/control chars, none of `/ \ ? #`, not `.` or `..`; unusable ID leaves payment unresolved unsaved.
* **Dispatch mapping:** `sendCharge` maps `providerhttp.ErrPreSend` -> `OutcomeUnavailablePreSend` (`retryable`); all other transport, timeout, redirect, oversized, or lost-reply errors -> `OutcomeUnconfirmed` (`uncertain` -> inquiry).
* **Five-way `Inquire`:** (1) terminal (`succeeded`/`declined`); (2) absent (`Found: false` on `404` or `{"charges":[]}`); (3) `processing`; (4) `OutcomeInquiryUnavailable` (lost `GET`, timeout, `3xx`, `401`/`403`, `429`, `5xx` — never proves absence); (5) inconsistent (bad/traversal `provider_charge_id` rejected pre-dial, ID/`merchant_ref` mismatch, duplicate charges, bad currency, `decline_code` on `succeeded`/`processing`, missing `charges`, bad JSON, oversized). `worker`/`recover` also verify `amount_minor`, `currency`, and `dedupe_scope` against PostgreSQL before emitting a fact.
* **Redaction:** static domain reason codes only (no raw bodies, redirect `Location`, keys, tokens, or private transport text); `Client` redacts fields in `fmt`/`slog`.

## Live provider verification checklist

Before enabling a live gateway (see [shared rules](../README.md#shared-rules-for-all-examples)), verify:

1. `Idempotency-Key` retention, post-expiry, concurrent serialization, key rotation, and `500`/timeout caching.
2. Availability, consistency, read-after-write lag, and `404`-vs-empty-list for `merchant_ref` and `provider_charge_id` lookups.
3. Account/sandbox/live/regional/path scoping of keys and `merchant_ref` uniqueness, plus edge TLS/HTTP/2 and redirects.
4. Async flows (3DS/SCA, auth/capture, webhooks, late reversals, chargebacks), PCI-DSS tokenization, and rate limits.

## Verify locally

```sh
just tools
export PATH="$PWD/.tools/bin:$PATH" GOENV=off GOFLAGS='' GOWORK=off GOTOOLCHAIN=local
go test -race -count=1 ./examples/payments/...
python3 -IB dev/check_no_skip.py -- go test -race -count=1 -tags=integration ./examples/payments/integration
python3 -IB dev/check_no_skip.py -- go test -race -count=1 -tags=integration -run '^TestInventoryPaymentsSagaAdoption$' ./tests/adoption
```

| Tests | File | Coverage |
| --- | --- | --- |
| `TestPaymentReconciliationSuite`, `TestPaymentSchemaUpgradeAndVariantABoundary` | [payment_reconciliation_test.go](integration/payment_reconciliation_test.go) | `X-Attempt-Id` vs active PG attempt post-commit/pre-kill, POST/inquiry/debit counts across restart, missing facts on invalid replies, ref recovery, legacy bad-ID confirmation, Variant A upgrade. |
| `TestPaymentsStandaloneAdoption` | [payment_adoption_test.go](integration/payment_adoption_test.go) | Standalone copy, tests, binary builds without `events/`. |
| `TestInventoryPaymentsSaga` | [saga_test.go](../inventory/integration/saga_test.go) | Cross-DB handoff, redelivery, balances, restart auto-retry, lost-ack redelivery. |
| `TestInventoryPaymentsSagaAdoption` | [saga_adoption_test.go](../../tests/adoption/saga_adoption_test.go) | Copied migrators, grants, subscriber closing PG + NATS on stock-grant refusal. |
