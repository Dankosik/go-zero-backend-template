# Ordered draft projection

This disposable subscriber owns the projection database. Audit keeps its independent append-only history. Both services can consume the same draft without sharing receipts or database access.

## Contract

The `PROJECTION_ORDERS` durable reads `orders.*.v1` from `ORDERS`. The logical subscription is `projection.orders`. The fixture accepts two facts from `urn:example:orders`, both carrying the original [OrderDrafted](../../api/events/orders/events/v1/order_drafted.proto) bytes.

| Subject | Legal transition |
| --- | --- |
| `orders.drafted.v1` | Create the entity at revision 1. |
| `orders.amended.v1` | Advance by one revision, keep the same product and change the quantity. |

Each accepted transition produces one River publication job for `projection.applied.v1` on `PROJECTIONS`. The follow-up has its own UUIDv7, names the source event in `ce-causationid` and carries the same entity, revision and payload bytes. The relay checks the stored destination, subject and binding before publishing. Delivery may repeat. The receiver makes no assumption about publication order.

## Commit and recover

Use `New` with a pool connected as `projection_worker`. The caller owns the pool and JetStream connections. `Run` operates the subscription and repairs ready gaps for that logical consumer until cancellation or a worker error. Supply the stream generation established during provisioning. Start the River relay separately with `Store.Authorize` and a publisher for the allowed destination.

1. `Apply` runs inside the caller’s transaction. It reserves both the event ID and the entity revision in `app.projection_changes`. A replay must match the immutable identity, including the original timestamp spelling and payload digest. A different fact claiming either key is a conflict.
2. A future revision retains the validated delivery, including the original source coordinates, headers and body. `app.pending_event` exposes the missing predecessor and time first received. Commit before acknowledging the delivery. Pending work has no applied Inbox receipt, projection mutation or publication.
3. Recover a missing predecessor through the ordinary consumer or an authorized subscriber redrive using the producer’s original event. Do not invent a replacement from the current snapshot. If trustworthy history is unavailable, keep the gap and escalate to the producer.
4. `Repair(ctx, logical)` selects one ready successor under a row lock. It returns true after a committed application or conflict capture. A false result with no error means there was no available successor. The worker repeats after progress and scans on startup and after idle periods. Transient errors leave the original available for another run.
5. The applied receipt, projection, mandatory `InsertTx` and closure of the pending record commit together. A delayed contradiction goes to quarantine with the original evidence. Its successors stay blocked for investigation. For recovery, `Match` requires the matching receipt, applied transition and retained job binding. River cleans up completed jobs after seven days. If the job is missing and the receipt and projection still match, redrive and reconciliation return an uncertain outcome. Investigate the missing evidence before closing the case.

Preserve the projection, change journal, Inbox, quarantine, recovery decisions and River history together. Fence both workers before restoring. Keep the previous reader available while rollback may need to read these deliveries and job versions. This fixture has no automatic gap expiry or owner history fetch.

Migration 00005 builds a partial index on pending changes in consumer and receipt order. It runs concurrently outside a transaction so that a populated journal can continue to accept deliveries. Each transition into or out of the pending set adds index maintenance. If the build is interrupted, inspect the index and migration journal before retrying. Follow the [release recovery procedure](../../../../../../docs/operations/release.md). Older readers can continue using the expanded schema.

## Rehearse locally

Use the repository’s Go toolchain, Docker and pinned `nats` and `nats-server` binaries on PATH. From the repository root run

```sh
go test -count=1 -tags=messaging ./tests/adoption/testdata/messaging/services/projection
```

`TestProjectionContinuation` removes the worker’s sequence privilege to force an enqueue rollback, restores it, retries and tests duplicate, contradictory and cross-subscription deliveries. `TestProjectionRepairAfterRestart` kills the subscriber after an acknowledged gap and an unrelated successful draft. The replacement consumes the predecessor, repairs the gap and handles a repeat at a fresh stream sequence. The test checks the resulting River jobs and reads the emitted events from a single-node JetStream server.
