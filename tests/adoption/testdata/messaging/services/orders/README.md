# Disposable draft producer

This fixture uses a synthetic buyer and an isolated Catalog. The clean product exporter omits both services. From the template root, check the Catalog deadline on loopback and then exercise the mounted route. The second test requires Docker.

```sh
go test -count=1 -run '^TestCatalogBudget$' ./tests/adoption/testdata/messaging/services/orders/internal/logic
go test -count=1 -tags messaging -run '^TestOrdersReplay$' ./tests/adoption/testdata/messaging/services/orders/internal/handler
```

`TestOrdersReplay` builds [Catalog](../catalog/cmd/catalog/main.go), provisions the Orders database and mounts the REST route on two independent service contexts. It blocks publication inside the winning transaction, observes two competing inserts waiting in PostgreSQL and checks the committed rows from a fresh connection. It also checks refusal, rollback, access revocation and replay with Catalog stopped. The [process rehearsal](../../../../../e2e/messaging_test.go) exercises a lost COMMIT reply and the relay separately.

## Save a draft

With the fixture running on the addresses in [orders.yaml](etc/orders.yaml) and [catalog.yaml](../catalog/etc/catalog.yaml), send one scoped, quoted UUID. Keep it across retries.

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

On a miss, Orders reserves 900 ms of its 1,800 ms request budget for persistence and the response. This includes the [peer client's 50 ms caller reserve](../../../../../../docs/decisions/foundation.md#what-starts). Catalog gets the remaining time up to 400 ms. With 900 ms or less left, Orders skips Catalog, rechecks for a concurrent receipt and returns 504 if the key is still unbound. The accepted price is the peer snapshot at lookup time. Placement would require its own decision.

The [Orders image probe](smoke/orders/smoke_test.go) checks the saved key and a new intent once each during a Catalog outage. During startup and drain setup, Catalog may still be connecting after Orders reports ready. Only an explicit 503 permits another attempt within the probe deadline, with the same buyer, key and payload. The durable receipt makes that retry safe. Keep this policy specific to operations with verified replay.

The API claims the creation key on the draft under Read Committed. The claim covers tenant, principal and key for this one operation. A losing insert reads the receipt in a subsequent statement and rolls back its empty transaction. The winner stores a draft with a 30-minute deadline, one immutable publication job, one scheduled expiry job and a receipt in one transaction. The receipt binds the operation, comparison and response versions, input, 201 result, event ID, publication job ID and independent digest. Only job history holds the wire bytes. The fixture retains successful receipts indefinitely. An edit or expiry leaves the historical reply unchanged.

| Status | Meaning |
| --- | --- |
| 201 | The original draft fields, ID, deadline, revision and status. Publication and Audit may still be pending. |
| 400 | Invalid key or input. |
| 401 / 403 | Missing credentials or denied access. |
| 409 `version_conflict` | Refresh the offer. This refusal leaves the key unbound. |
| 409 `idempotency_in_progress` | This replica is processing the same intent. Retry with the same key. |
| 422 `idempotency_payload_mismatch` | A committed request used this key with different terms. |
| 500 `outcome_unknown` | Reconcile only the original intent and key on the primary. A miss can race an unfinished commit. |
| 502 / 503 | Invalid peer reply or dependency unavailable. Retry within budget. |
| 504 | The deadline prevented acceptance before COMMIT. |

## Publication

[orders-worker](cmd/orders-worker/main.go) loads its own [PostgreSQL and JetStream settings](etc/orders-worker.yaml). Before starting the shared River process, it checks that the worker login can read the columns used to look up the publication binding. If this check fails, the process exits before taking publication or draft expiry jobs. Before each send it checks the saved route, typed payload and digest against the immutable receipt. The API has neither broker access nor a worker registry. A failed or uncertain send stays subject to River retry and recovery. Investigate retained exhausted jobs through [orders-repair](cmd/orders-repair/main.go).

The process tests set `RELAY_BEFORE_PUBLISH_FILE` or `RELAY_PUBACK_FILE` to pause the worker at a publication boundary, and `RELAY_REVOKE_ORDERS=1` to deny authorization. These controls belong only to the disposable fixture.

The Catalog RPC source is [catalog.proto](../../api/proto/catalog/v1/catalog.proto). To regenerate the test bindings with the repository's pinned plugins on PATH, run the following from the template root.

```sh
cd tests/adoption/testdata/messaging
buf lint api/proto
buf generate api/proto --template '{"version":"v2","plugins":[{"local":"protoc-gen-go","out":"internal/gen","opt":"module=example.com/backend/tests/adoption/testdata/messaging/internal/gen"},{"local":"protoc-gen-go-grpc","out":"internal/gen","opt":"module=example.com/backend/tests/adoption/testdata/messaging/internal/gen"}]}'
```
