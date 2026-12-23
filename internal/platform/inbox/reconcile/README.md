# Reconcile a stopped subscription

The recovery command runs once and exits. Schedule it separately from the subscriber, including while pulls are stopped. Read its last **completed** pass in the subscriber's PostgreSQL database. A completed pass can still have outstanding work.

Registration (`-init`) and subscriber startup require a logical consumer, durable and generation without leading or trailing whitespace. To scan an existing registration, omit `-init` and supply the exact stored identity. Changing a name during recovery can select a different receipt or quarantine record.

## Run the Audit fixture

Apply the [Audit migrations](../../../../examples/messaging/audit/migrations) in order. Provision [ORDERS and its durable](../../../../deploy/nats/testdata) and a recovery identity that can read stream information and messages from ORDERS and JS_ADVISORIES. Adapt [audit-reconcile.yaml](../../../../examples/messaging/audit/etc/audit-reconcile.yaml) with the recovery certificate, key and reply prefix and a separate pool for the Audit worker login. The logical consumer, durable and generation must agree with the subscriber.

Run from the repository root. Set `RECOVERY_CONFIG` to that configuration file.

```sh
go build -o /tmp/audit-reconcile ./examples/messaging/audit/cmd/audit-reconcile
/tmp/audit-reconcile -f "$RECOVERY_CONFIG" -init -start 1
/tmp/audit-reconcile -f "$RECOVERY_CONFIG"
```

At provisioning, register the agreed **inclusive** start. The example uses 1 for the original deliver-all subscription. The command passes the same grace period to `Register` and `Scan`. Registration checks that the window is nonnegative and strictly below the stream's MaxAge before inserting the subscription. Repeating identical registration is safe. Changing the start, route, durable or filter for the same logical consumer and generation fails. Preserve the record and investigate any disagreement before proceeding.

The fixture gives ordinary processing 10 seconds from broker storage, covering three 3-second ACK waits in a healthy local run. `-window` adjusts the grace period. A zero window investigates every missing outcome immediately. Schedule scans and size history using the [capture budget](../../../../docs/architecture/messaging/operations.md). The fixture limits the pass to 30 seconds. Measure the actual window, worst duration, outage allowance and retention before adopting those settings.

## Read the result

* Each successful run prints one JSON report. Check `completed_at`, `duration_ms`, `generation` and `through_sequence` against the schedule and stream. A nonzero exit requires investigation. Earlier copies may already have committed, including when a commit reply was lost. Read durable state and rerun with the original identity.
* Alert on stale completion, a missing advisory stream, unreadable advisories, open ranges, rising quarantine and a shrinking margin to `earliest_deadline`. The latter estimates age expiry of the oldest still-pending original. A purge or shortened retention can remove it sooner. `advisories_available` describes the advisory read. `unverified_advisories` counts unusable references. Inspect their source history before acting.
* `pending` counts eligible messages still within grace. `captured` counts successful transfers into quarantine during this pass. A missing outcome can still commit late. Keep the case until an authorized [redrive or disposition](../../../../docs/architecture/messaging/recovery.md#controlled-redrive) verifies the outcome. The scan never delivers, acknowledges or replays business effects.
* `open_ranges` and `oldest_open_at` cover all generations of the logical consumer. A range bounds possible affected positions. A filtered stream can contain unrelated subjects, so the interval length cannot establish how many effects are missing.

```sql
SELECT logical_consumer, stream_generation, stream, subject_filter, start_sequence,
       through_sequence, pending_sequences, earliest_deadline, completed_at, duration_ms
FROM app.inbox_subscription;

SELECT logical_consumer, stream_generation, from_sequence, to_sequence, detected_at, reason
FROM app.inbox_reconcile_gaps WHERE state = 'open' ORDER BY detected_at;
```

The worker can open a range. Only the owner can close it. Consult producer records, replay decisions and surviving originals. With evidence, set `state` to `verified`. An authorized acceptance of residual uncertainty uses `disposed`. Record `resolved_by`, `resolved_at` and a nonempty `note` with evidence or affected dependents. Restrict the update to the exact logical consumer, generation, inclusive bounds and open state. Require one affected row. Retain the original interval.

## Coverage and failure boundaries

The small-history implementation supports one exact subject and a bounded Limits stream. It inspects retained maximum-delivery advisories using exact sequence reads. If advisory access fails, it still attempts the independent scan. The scan walks the entire retained filter up to the captured LastSeq. The ACK floor and pending counters play no part. The Audit fixture has no parked business revisions.

The scan reads receipts and quarantine copies without opening a transaction for each delivery. Before capturing an unresolved message it checks the stream generation again, then rechecks both stores inside the write transaction. A late commit can therefore prevent a redundant capture. Broker requests run outside database transactions. A pass that needs many captures performs additional reads. Include this case when measuring the recovery budget.

The final read checks FirstSeq, deleted positions and stream creation time. Its MaxAge determines the earliest pending expiry. If that retention period no longer covers the processing window, the pass fails without advancing coverage. The coverage transaction preserves previously pending positions that became unavailable, excludes proven decisions and records unverified intervals. It rejects a competing completion based on older coverage. Retry an interrupted scan under the same registration.

Stream recreation or sequence regression invalidates prior coverage. Fence stale writers, reconcile both histories and register a new operator-assigned generation. Restored messages can predate the recreated stream. The scan checks those originals under the new registration and treats earlier advisories as unverified. After a divergent restore the operator must change the generation even if the automatic checks cannot detect a change. See [independent restore](../../../../docs/architecture/messaging/recovery.md#restore-independently-backed-up-stores).

Run the [recovery tests](../../../../tests/resilience/reconcile_test.go) with Docker and the pinned NATS tools on PATH.

```sh
go test -count=1 -race -tags integration -run '^TestReconcile' ./tests/resilience
```
