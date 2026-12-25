# Retained River arguments and publication repair

[`publish_event_v1.json`](../../../internal/platform/outbox/record/testdata/publish_event_v1.json) freezes an Orders event with a nanosecond timestamp (checked by every supported reader for bytes, ID, route, trace, decision binding); `order_draft_expiry_v1.json` is decoded by Orders expiry tests. Keep files immutable; register new `publish_event_*.json` in `TestRetainedPublication` and `order_draft_expiry_*.json` in `TestRetainedExpiryArguments`.

```sh
# Ordinary (no external services)
go test -count=1 ./internal/platform/outbox/... ./examples/messaging/orders/integration/expiry

# Disposable repair rehearsal (Docker + pinned NATS on PATH)
go test -count=1 -tags=integration ./examples/messaging/orders/integration/repair
```

Publication sends to an unread reply inbox so River retries exact bytes/ID for duplicate ACK (30 s duplicate window for retry scheduler). Repair interrupts the final claim pre-`Work` and post-`PubAck`, ages claims for leader rescue, adds a cancelled job and checks stream evidence, River rows, bindings, unauthorized attempts and the decision journal post-interruption.

## Retiring a job kind

Docker only, no NATS ([`river_test.go`](../messaging/river_test.go)):

```sh
go test -count=1 -tags=integration -run '^TestRetainedRiverHistory$' ./tests/compatibility/messaging
```

Exercises a fixture v1 review kind across all eight River states:

* Expiry worker missing v1 refuses leadership and leaves rows untouched; registering v1 for maintenance enables scheduling and cross-queue rescue.
* Replacement v2 executor reads the v1 alias, preserves the original event ID and completes the job.
* Compares app vs worker logins via `JobRetryTx` across pending/final states, using a table lock to delay cleanup of a 30-day-old completed row so retry wins post-election. Though `repair.Lock` rejects local work, another River client can still retry it under the same worker login ([leader policy](../../../internal/platform/jobs/README.md#leader-policy-and-rollout)).

## Orders operator procedure

1. **Isolate owner:** Stop competing claims/repairs; check original decision and subscriber/provider outcomes; recover trusted stream history before relying on it; resolve routing changes via producer owner.
2. **Mount scoped inputs:** Use [operator config](../../../examples/messaging/orders/etc/orders-repair.yaml) with Orders worker login and scoped recovery creds; controller mounts trusted config + private approval file (`actor` must match operator). Restrict worker-login custody separately (mutates River rows); qualify prod identity/auth outside this fixture.
3. **Single-use approval** (mode `0600`/`0400`, unique UUID `approval_id`, exact `job_id`/`event_id`/`state`/`attempt`, bounded non-sensitive `reason`/`dependent_outcome`; inspect example):

```json
{
  "approval_id": "8d899fff-8556-456d-bd1f-75655ca86543",
  "job_id": 41,
  "event_id": "019b9523-d718-7871-9e50-8abedb47bcb7",
  "state": "discarded",
  "attempt": 1,
  "actor": "dispatch",
  "action": "inspect",
  "reason": "Last claimant stopped before completion"
}
```

4. **Run once:** `go run ./examples/messaging/orders/cmd/orders-repair -f /run/orders-repair/operator.yaml`. Check scanned range and last matching sequence (**zero is inconclusive** on expired history), inspect `app.publication_repair` by `approval_id` and compare surviving decision. On error/lost reply, check for committed record and let active txs settle first.
5. **Authorize disposition:** Approve `retry` (repeat safe, publication unconfirmed) or `dispose` (confirmed or explicitly closed), each with a new `approval_id` and nonempty `dependent_outcome`. Retain journal and job through recovery; retries require independent confirmation of ID, publication and subscriber outcomes (`dispose` records ownership, not delivery).
