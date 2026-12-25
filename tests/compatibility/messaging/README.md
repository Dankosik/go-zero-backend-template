# Read retained messaging history

[Prerequisites](../../messaging.md#reproduce-a-failure) · [Rollout decision](../../messaging-release.md) · [Restore](../../../docs/operations/restore.md)

Requires Docker on `PATH` (repo root):

```sh
GOENV=off GOFLAGS='' GOWORK=off GOTOOLCHAIN=local go test -mod=readonly -tags=integration \
  -count=1 -v -run '^TestRetainedRiverHistory$' ./tests/compatibility/messaging
```

[`river_test.go`](river_test.go) exercises River maintenance leader succession across all 8 retained job states, kind aliases, unknown-kind refusal and retry grants (see [retiring a job kind](../jobs/README.md#retiring-a-job-kind)). Release owners must separately test the actual predecessor binary against expanded schema/data ([rollout decision](../../messaging-release.md)).
