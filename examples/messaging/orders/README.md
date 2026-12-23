# Orders draft producer

The [handler](internal/handler/draft.go) calls the supplied authorization function before reading the body. Return a verified tenant and principal plus a product permission check. A missing identity gives 401. Missing or denied permission gives 403 even for a saved receipt. The [integration command](integration/cmd/orders/main.go) uses a [synthetic buyer](integration/buyer/access.go) and an isolated Catalog. From the repository root, check the Catalog deadline on loopback and then exercise the mounted route. The second command requires Docker.

```sh
go test -count=1 -run '^TestCatalogBudget$' ./examples/messaging/orders/internal/logic
go test -count=1 -tags=integration -run '^TestOrders(CatalogDeadline|Replay)$' ./examples/messaging/orders/integration/handler
go test -count=1 -tags=integration -run '^TestDraftCancelTransition$' ./examples/messaging/orders/integration/handler
```

`TestOrdersCatalogDeadline` holds a Catalog lookup until the RPC expires. It checks the HTTP response and the database with and without a concurrent winner. It also checks unavailability and recovery.

`TestOrdersReplay` builds [Catalog](../integration/cmd/catalog/main.go), provisions the Orders database and mounts the REST route on two independent service contexts. It blocks publication inside the winning transaction, observes two competing inserts waiting in PostgreSQL and checks the committed rows from a fresh connection. It also checks refusal, rollback, access revocation and replay with Catalog stopped. The [process rehearsal](../../../tests/e2e/messaging_test.go) exercises a lost COMMIT reply and the relay separately.

`TestDraftCancelTransition` races `POST /v1/drafts/:draftId/cancel` against the real [expiry worker](internal/expiryworker/worker.go) with each side winning, holds a winning cancel at `COMMIT` to lose the database reply while a second replica replays the same key, checks the deadline boundary after a rolled-back row lock, checks an overdue draft while the worker is stopped, checks stale-revision delivery, verifies that a `409` refusal leaves the key unbound across `expiry.Extend` before a successful cancel and replay, revokes product access before replay and exercises readiness grant checks, lock timeouts and observability.

## Save a draft

Set `Peers.Catalog.Target` in [orders.yaml](etc/orders.yaml) to the [test Catalog](../integration/cmd/catalog/main.go) listener. Its default address is `127.0.0.1:8090`. With the fixture running, send one scoped, quoted UUID. Keep it across retries.

```sh
buyer=fixture-buyer
curl -i http://127.0.0.1:8080/v1/drafts \
  -H "Authorization: Bearer $buyer" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: "30000000-0000-4000-8000-000000000001"' \
  --data '{"productId":"00000000-0000-4000-8000-000000000001","quantity":1,"amountMinor":100,"currency":"USD","offerRevision":7}'
```

The fixture accepts a positive int32 quantity and a nonnegative expected unit amount in USD minor units. Explicit zero is an offer check. Missing or null amount fails validation. The synthetic grant covers this product only. If configured, `ORDERS_ACCESS_FILE` must contain exactly `allow` on each attempt. Catalog appends one line per lookup to `CATALOG_CALLS` when configured.

An authorized retry reads the saved decision on the primary before requesting capacity or calling Catalog. Startup and `/readyz` execute a bounded, zero-row query under the API login to check access to the columns used for replay. An empty receipt table passes. The API stays ready while only Catalog is down.

On a miss, Orders uses [rpcclient.WithReserve](../../../internal/platform/peer/rpcclient/client.go) to keep 900 ms of its 1,800 ms request budget for persistence and the response. This replaces the ordinary 50 ms reserve. Catalog gets the remaining time up to 400 ms. With 900 ms or less left, Orders skips Catalog.

After a skipped or failed lookup, Orders uses the original request context to check for a concurrent winner while time remains. If the key is still unbound, a depleted budget or expired RPC gives 504 `timeout`. An unavailable Catalog gives 503 `dependency_unavailable`. Neither failure leaves a receipt. The accepted price is the peer snapshot at lookup time. Placement would require its own decision.

The [route test](integration/handler/draft_test.go) checks a saved key and a new intent during a Catalog outage. Catalog may still be connecting after Orders reports ready. Retain the same buyer, key and payload across retries so a late commit can be recovered.

The API claims the creation key on the draft under Read Committed. The claim covers tenant, principal and key for this one operation. A losing insert reads the receipt in a subsequent statement and rolls back its empty transaction. The winner stores a draft with a 30-minute deadline, one immutable publication job, one scheduled expiry job and a receipt in one transaction. The receipt binds the operation, comparison and response versions, input, 201 result, event ID, publication job ID and independent digest. Only job history holds the wire bytes. The fixture retains successful receipts indefinitely. An edit or expiry leaves the historical reply unchanged.

| Status | Meaning |
| --- | --- |
| 201 | The original draft fields, ID, deadline, revision and status. Publication and Audit may still be pending. |
| 400 | Invalid key or input. |
| 401 / 403 | Missing credentials or denied access to the requested or previously saved product. |
| 409 `version_conflict` | Refresh the offer. This refusal leaves the key unbound. |
| 409 `idempotency_in_progress` | This replica is processing the same intent. Retry with the same key. |
| 422 `idempotency_payload_mismatch` | The buyer can access both products and a committed request used this key with different terms. |
| 500 `outcome_unknown` | Reconcile only the original intent and key on the primary. A miss can race an unfinished commit. |
| 502 / 503 | Invalid peer reply or dependency unavailable. Retry within budget. |
| 504 | The deadline prevented acceptance before COMMIT. |

## Cancel an active draft

Send one scoped, quoted UUID in `Idempotency-Key` and the observed `expectedRevision` to `POST /v1/drafts/:draftId/cancel`. The [cancel store](internal/repository/cancel.go) reuses [the shared receipt table](migrations/00004_draft_cancel.sql) and [postgres.Write](../../../internal/platform/postgres/transaction.go) under Read Committed without adding an event, queue or worker cancellation.

```sh
curl -i "http://127.0.0.1:8080/v1/drafts/$draft_id/cancel" \
  -H "Authorization: Bearer $buyer" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: "30000000-0000-4000-8000-000000000002"' \
  --data '{"expectedRevision":1}'
```

The API looks up `cancel_draft` in `app.request_receipt` on the primary first. On a miss, `idempotency.SaveTx` elects one writer per `(tenant_id, principal_id, 'cancel_draft', idempotency_key)` before `SELECT ... FOR UPDATE` locks the draft row and `UPDATE app.order_draft` enforces `status = 'draft'`, `revision = expectedRevision` and `expires_at > clock_timestamp()`. Only a successful `200` cancellation binds the idempotency key and saves a receipt. A refused first attempt leaves an unused key free. A retry evaluates current access, state, revision and deadline again. For example, after `expiry.Extend` raises the draft to `expectedRevision` with a future deadline, the same unbound key can succeed. If access is later revoked, the server denies replay without removing the existing binding. Restoring access lets the caller retrieve the original result. Both `Lookup` and the conflict branch of `SaveTx` authorize the saved draft's `principal_id` and `product_id` before comparing `{draftId, expectedRevision}` and return the historical receipt without reading live `status` or `revision`.

| Status | Meaning |
| --- | --- |
| 200 | The historical `{draftId, status:"cancelled", revision}` saved for this key. |
| 400 | Invalid key, draft ID, query string or `expectedRevision`. |
| 401 / 403 | Missing credentials, missing grant or revoked access to the saved or requested draft's product. |
| 404 | Draft absent or owned by another principal. |
| 409 `conflict` | The draft is already expired or past PostgreSQL `clock_timestamp()`. Leaves the key unbound. |
| 409 `version_conflict` | The draft is not at `expectedRevision` or is already cancelled under another key. Leaves the key unbound. |
| 422 `idempotency_payload_mismatch` | The caller can access both targets and this key was committed for a different draft or revision. |
| 500 `outcome_unknown` | Commit outcome is unknown; retry only the original request and key on the primary. |
| 503 `dependency_unavailable` | Database unavailable or lock wait exceeded `lock_timeout`; retry with the same key. |
| 504 `timeout` | The request deadline expired before COMMIT. |

## Publication and expiry

Both commands use the [Orders worker grants](migrations/00002_river.sql) and the [Orders registry](internal/jobregistry/registry.go). The API saves obligations under the application login. It needs neither a broker connection nor a worker registry.

* [orders-jobs](cmd/orders-jobs/main.go) uses [PostgreSQL alone](etc/orders-jobs.yaml) to execute expiry checks on `default`. Before starting River it checks the worker login can read the draft identity, state, revision and deadline and update the status and revision. Missing grants stop startup before a claim can consume the last attempt. The process can rescue a stranded publication while JetStream is offline.
* [orders-worker](cmd/orders-worker/main.go) uses [PostgreSQL and JetStream](etc/orders-worker.yaml) to execute `publish`. It checks access to the publication binding before starting River. Before each send it checks the saved route, typed payload and digest against the immutable receipt. A failed or uncertain send stays subject to River retry and recovery. Investigate exhausted jobs through [orders-repair](cmd/orders-repair/main.go).

If JetStream drain fails or exceeds its one-second budget, `orders-worker` exits with status 1 and reports `jetstream_drain` separately from any startup failure. The [shutdown rehearsal](../../../tests/e2e/messaging_shutdown_test.go) pauses the broker after successful publication. Check the recorded publication result before retrying.

Either command can become the maintenance leader for the entire database. When adding a kind, register its handler on the executing command and its argument type with `jobs.RegisterMaintenance` on every other leader. Deploy those readers before enabling any new writes. Retain decoders and aliases for all retryable, parked or restorable work. Before rollback, stop incompatible writes and keep compatible leaders until the older readers can handle every retained job.

The [worker rehearsal](../integration/worker_recovery_test.go) builds both commands and their [fault injection variants](integration/cmd). With the [messaging prerequisites](../README.md#verify-from-the-repository-root) available, run it from the repository root.

```sh
go test -tags=integration -count=1 -timeout=15m -run '^TestWorkerRecovery$' ./examples/messaging/integration
```

The test kills real claimants and moves their `attempted_at` timestamps back two minutes to exercise rescue. River elects the replacement on its usual lease. The run establishes no production recovery time.

Only the fixture uses `EXPIRY_HOLD_FIRST=1` to block the first local attempt, `RELAY_BEFORE_PUBLISH_FILE` and `RELAY_PUBACK_FILE` to pause delivery, and `RELAY_REVOKE_ORDERS=1` to deny authorization.

Use `just generate` to rebuild the [Catalog](../../rpc/api/proto/catalog/v1/catalog.proto) and [event](../api/events/orders/events/v1/order_drafted.proto) bindings.
