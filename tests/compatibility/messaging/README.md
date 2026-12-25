# Read retained messaging history

[Prerequisites](../../messaging.md#reproduce-a-failure) · [Rollout decision](../../messaging-release.md) · [Restore](../../../docs/operations/restore.md)

Requires Docker and pinned NATS tools on `PATH` (repo root):

```sh
GOENV=off GOFLAGS='' GOWORK=off GOTOOLCHAIN=local go test -mod=readonly -tags=integration \
  -count=1 -v -run '^TestRetained(Messaging|River)History$' ./tests/compatibility/messaging
```

[`release_test.go`](release_test.go) and [`history_test.go`](history_test.go) run **current readers** against independent Orders and Projection histories in [`testdata/previous.sql`](testdata/previous.sql):

* **Orders:** Read original `201` under app role post-expiry; run `orders-jobs` with [saved expiry/publication jobs](../jobs/) without a broker (overdue draft updates once, publication unclaimed); start JetStream + `orders-worker`, verify ID, destination, immutable headers and bytes match saved job; re-read `201`.
* **Projection:** Quarantine a [first revision](../events/) and park its successor pre-migration; apply redrive migration with both rows present; reopen, authorize one redrive, repair pending revision and verify quantity, receipts, continuation jobs and closed case ([`history_test.go`](history_test.go) also verifies headers, payload and event time).

River state retirement (`river_test.go`): see [retiring a job kind](../jobs/README.md#retiring-a-job-kind). Release owners must separately test the actual predecessor binary against expanded schema/data ([rollout decision](../../messaging-release.md)).
