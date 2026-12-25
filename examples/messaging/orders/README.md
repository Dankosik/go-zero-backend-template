# Orders draft producer

The [handler](internal/handler/draft.go) runs caller-supplied authorization before reading the body (`401` missing identity; `403` missing/denied permission even on saved receipts). [integration/cmd/orders](integration/cmd/orders/main.go) uses a [synthetic buyer](integration/buyer/access.go) and isolated Catalog.

## Save a draft (`POST /v1/drafts`)

Point `Peers.Catalog.Target` in [orders.yaml](etc/orders.yaml) at [test Catalog](../integration/cmd/catalog/main.go) (default `127.0.0.1:8090`), then send a scoped, quoted UUID to `127.0.0.1:8080` (keep buyer, key, and payload across retries):

```sh
buyer=fixture-buyer
curl -i http://127.0.0.1:8080/v1/drafts \
  -H "Authorization: Bearer $buyer" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: "30000000-0000-4000-8000-000000000001"' \
  --data '{"productId":"00000000-0000-4000-8000-000000000001","quantity":1,"amountMinor":100,"currency":"USD","offerRevision":7}'
```

- **Fixture inputs & hooks:** positive `int32` quantity, nonnegative USD minor amount (`0` checks offer; missing/null fails); synthetic grant covers that product only. `ORDERS_ACCESS_FILE` (if set) must contain exact `allow` per attempt; `CATALOG_CALLS` appends one line per lookup.
- **Replay & readiness:** retries read the primary receipt before capacity/Catalog checks. Startup and `/readyz` run a bounded zero-row column query under API login (empty table passes; API stays ready while Catalog is down or connecting).
- **Budgets & fallback:** on miss, [rpcclient.WithReserve](../../../internal/platform/peer/rpcclient/client.go) reserves `900 ms` of the `1,800 ms` request budget for persistence/response (replacing default `50 ms`); Catalog gets remaining time up to `400 ms` (`<= 900 ms` left skips Catalog). Post-skip/failure rechecks primary for a concurrent winner on the original context; unbound budget expiry returns `504 timeout`, unavailable Catalog returns `503 dependency_unavailable` (no receipt written). Price is lookup-time snapshot; placement needs its own decision.
- **Persistence:** Read Committed `(tenant, principal, key)` claim; losers read winning receipt and roll back. Winner commits draft (`30m` deadline), publication job, expiry job, and receipt (op, comparison/response versions, input, `201` result, event ID, publication job ID, independent digest; wire bytes live only in job history; successful receipts kept indefinitely; edits/expiry preserve historical reply).

| Status | Meaning |
| --- | --- |
| `201` | Original draft fields, ID, deadline, revision, status (publication/Audit may lag). |
| `400` | Invalid key or input. |
| `401` / `403` | Missing credentials or denied access to requested/saved product. |
| `409 version_conflict` | Offer mismatch; leaves key unbound. |
| `409 idempotency_in_progress` | Same replica processing intent; retry with same key. |
| `422 idempotency_payload_mismatch` | Access to both products; key committed with different terms. |
| `500 outcome_unknown` | Reconcile original intent/key on primary (miss can race commit). |
| `502` / `503` | Invalid peer reply or dependency unavailable; retry in budget. |
| `504` | Deadline prevented acceptance pre-`COMMIT`. |

## Cancel an active draft (`POST /v1/drafts/:draftId/cancel`)

[cancel.go](internal/repository/cancel.go) reuses `app.request_receipt` ([00004_draft_cancel.sql](migrations/00004_draft_cancel.sql)) and [postgres.Write](../../../internal/platform/postgres/transaction.go) under Read Committed (no event, queue, or worker cancellation):

```sh
curl -i "http://127.0.0.1:8080/v1/drafts/$draft_id/cancel" \
  -H "Authorization: Bearer $buyer" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: "30000000-0000-4000-8000-000000000002"' \
  --data '{"expectedRevision":1}'
```

Checks `cancel_draft` on primary first; on miss, `idempotency.SaveTx` elects writer per `(tenant_id, principal_id, 'cancel_draft', idempotency_key)`, locks draft via `SELECT ... FOR UPDATE`, and updates `app.order_draft` requiring `status = 'draft'`, `revision = expectedRevision`, and `expires_at > clock_timestamp()`. Only `200` binds key; refusals leave it unbound (succeeds after `expiry.Extend` raises revision/deadline). Revoked access denies replay without removing binding (restoring access recovers result). Both `Lookup` and `SaveTx` conflict authorize saved `principal_id` + `product_id` before comparing `{draftId, expectedRevision}`, returning historical receipt without reading live `status`/`revision`.

| Status | Meaning |
| --- | --- |
| `200` | Historical `{draftId, status:"cancelled", revision}`. |
| `400` | Invalid key, draft ID, query string, or `expectedRevision`. |
| `401` / `403` | Missing credentials/grant or revoked product access. |
| `404` | Draft absent or owned by another principal. |
| `409 conflict` | Expired or past `clock_timestamp()`; key unbound. |
| `409 version_conflict` | Wrong `expectedRevision` or cancelled under another key; key unbound. |
| `422 idempotency_payload_mismatch` | Access to both targets; key committed for another draft/revision. |
| `500 outcome_unknown` | Unknown commit; retry original request/key on primary. |
| `503 dependency_unavailable` | DB unavailable or `lock_timeout` exceeded; retry same key. |
| `504 timeout` | Deadline expired pre-`COMMIT`. |

## Publication and workers

Both binaries share [worker grants](migrations/00002_river.sql) and [jobregistry](internal/jobregistry/registry.go) (API uses app login without broker/registry). Either can become DB maintenance leader; register executed kinds and sibling `jobs.RegisterMaintenance` kinds per [leader policy](../../../internal/platform/jobs/README.md#leader-policy-and-rollout) and [relay lifecycle](../../../internal/platform/outbox/README.md#shared-relay-runner-relayrunner).

- **[orders-jobs](cmd/orders-jobs/main.go) ([orders-jobs.yaml](etc/orders-jobs.yaml)):** PG-only expiry on `default`; checks draft read/update grants pre-start; rescues stranded publications while JetStream is offline.
- **[orders-worker](cmd/orders-worker/main.go) ([orders-worker.yaml](etc/orders-worker.yaml)):** PG + JetStream `publish`; checks binding access at startup and route/payload/digest per send; exhausted jobs use [orders-repair](cmd/orders-repair/main.go). JetStream drain failure/`1s` timeout exits `1` reporting `jetstream_drain` separately from startup errors ([shutdown rehearsal](../../../tests/e2e/messaging_shutdown_test.go); verify recorded publication pre-retry).
- **Fixture-only fault hooks ([integration/cmd](integration/cmd)):** `EXPIRY_HOLD_FIRST=1`, `RELAY_BEFORE_PUBLISH_FILE`, `RELAY_PUBACK_FILE`, `RELAY_REVOKE_ORDERS=1`.
- Run `just generate` to rebuild [Catalog](../../rpc/api/proto/catalog/v1/catalog.proto) and [event](../api/events/orders/events/v1/order_drafted.proto) bindings.

## Draft expiry

Producer saves deadline and [versioned check](internal/expiry/schedule.go) in one tx (PostgreSQL sets precision). Worker checks PG tx time, tenant, draft, status, and expected revision; transition increments revision once, committing completion, wake-up, and effect atomically. After commit error, worker checks primary once for completed job + draft with a dedicated `250 ms` budget even if cancelled; missing proof leaves recovery to River and service owner.

| Intervention | Evidence |
| --- | --- |
| Rollback save, re-save, `SIGKILL` pre-deadline | Empty tables post-rollback; job scheduled (0 attempts) post-crash; next leader completes once at/after deadline, exits cleanly on `SIGTERM`. |
| Pause rev-4 claimant across extend/cancel | Old check completes without expiry; rev-5 expires extended draft (linked span); [cancel.go](internal/repository/cancel.go) stays terminal ([cancel_race_test.go](integration/handler/cancel_race_test.go)). |
| Early claim or dropped successor coverage | Early check schedules replacement at deadline; uncovered revision unchanged with retained failure evidence. |
| Replace completion state or drop `COMMIT` reply | Rejected completion rolls back expiry; cancelled attempt confirms transition on fresh conn; cutting all conns leaves unconfirmed. |
| Unknown retained kind at leader start | Startup fails pre-election; other queue's running job untouched. |
| Kill claimant during `COMMIT` + pre-final `Work` | One tx aborts; next leader rescues interrupted work, schedules pending check, retains exhausted job without transition. |
| Age terminal jobs, overlapping drain, block cancel | Cleanup removes old completions only; successor finishes interrupted final attempt without failure; forced exit leaves running claim. |
| Explicit cancel or panic with marker | River cancels former, discards latter on last attempt; markers never enter persisted errors. |

Fault tests synthetically age `attempted_at` by `2m` and `finalized_at` by `30d` (normal River lease; establishes no delivery/recovery SLA). **Operator rules:** (1) inspect status, revision, deadline, and active/exhausted checks, preserving evidence and fixing missing rows/successor coverage before retry or scheduling current revision; (2) never edit an old job's expected revision in place—every edit keeping a draft open covers its new revision in the same commit; (3) future placement must check the authoritative deadline at its own decision point even when an overdue check is pending.

## Verify locally

With Docker (and [messaging prerequisites](../README.md#verify-from-the-repository-root) for `TestWorkerRecovery`), run from the repository root:

```sh
go test -count=1 -run '^TestCatalogBudget$' ./examples/messaging/orders/internal/logic
go test -count=1 ./internal/platform/jobs ./examples/messaging/orders/integration/expiry
go test -count=1 -tags=integration -run '^TestOrders(CatalogDeadline|Replay)$' ./examples/messaging/orders/integration/handler
go test -count=1 -tags=integration -run '^TestDraftCancelTransition$' ./examples/messaging/orders/integration/handler
go test -count=1 -tags=integration ./examples/messaging/orders/integration/expiryworker
go test -tags=integration -count=1 -timeout=15m -run '^TestWorkerRecovery$' ./examples/messaging/integration
```

- `TestOrdersCatalogDeadline` / `TestOrdersReplay` ([draft_test.go](integration/handler/draft_test.go)): Catalog deadline with/without winner, unavailability/recovery, two service contexts, blocked publication with competing inserts, revocation, replay with Catalog stopped (lost `COMMIT` + relay in [messaging_test.go](../../../tests/e2e/messaging_test.go)).
- `TestDraftCancelTransition` ([cancel_race_test.go](integration/handler/cancel_race_test.go)): cancel vs real expiry races, lost `COMMIT` + replica replay, deadline post-rolled-back lock, overdue with stopped worker, stale revision, `409` unbound key across `expiry.Extend`, revocation, readiness grants, lock timeouts, observability.
- [expiryworker/recovery_test.go](integration/expiryworker/recovery_test.go) & [TestWorkerRecovery](../integration/worker_recovery_test.go): isolated PG/admin controller (no NATS) for all 8 expiry interventions; real fault binaries with `2m` rescue aging.
