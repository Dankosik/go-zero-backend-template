# Read retained messaging history

[Local prerequisites](../../messaging.md#reproduce-a-failure) · [Rollout decision](../../messaging-release.md) · [Restore procedure](../../../docs/operations/restore.md)

With Docker and the pinned NATS tools on PATH, run from the repository root.

```sh
GOENV=off GOFLAGS='' GOWORK=off GOTOOLCHAIN=local go test -mod=readonly -tags=integration \
  -count=1 -v -run '^TestRetained(Messaging|River)History$' ./tests/compatibility/messaging
```

The [test](release_test.go) exercises the **current readers** against [stored work](testdata/previous.sql). Orders and Projection have independent histories.

* Read the original 201 under the application role after the draft expired. Run `orders-jobs` with the [saved expiry and publication jobs](../jobs/) and no broker. Check the overdue draft changes once and the publication remains unclaimed. Start JetStream and `orders-worker`, then compare the accepted ID, destination, immutable headers and bytes with the saved job. Read the original response again.
* Before applying the Projection redrive migration, quarantine a [first revision](../events/) and park its successor. Apply the migration with those rows present. Reopen the store, authorize one redrive, repair the pending revision and verify the resulting quantity, receipts, continuation jobs and closed case. The [history checks](history_test.go) also compare original headers, payload and event time.

The separate [River check](river_test.go) uses a fixture review kind to exercise all eight job states. An incomplete registry must refuse leadership. A compatible maintenance leader and a replacement executor must preserve the v1 job identity through recovery. See [retiring a job kind](../jobs/README.md#retiring-a-job-kind) for retry permissions and the cleanup boundary.

A release owner must test the actual preceding executable against the expanded schema and retained data. Keep every reader needed by live jobs, backups, replies, pending events and quarantine. Verify each eligible maintenance leader and executor before enabling a new kind. After the first incompatible write, exclude readers that cannot understand it and repair forward.
