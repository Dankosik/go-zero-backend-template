# Retained River arguments and publication repair

`publish_event_v1.json` freezes an Orders event with a nanosecond timestamp. The compatibility test checks the original bytes, ID, route, trace handling and decision binding. Decode this example with each supported reader. `order_draft_expiry_v1.json` is independently decoded by the service's expiry test.

Add each new `publish_event_*.json` to `TestRetainedPublication` and each `order_draft_expiry_*.json` to `TestRetainedExpiryArguments`. Keep the original files unchanged. Each named subtest runs the corresponding reader.

Run ordinary checks from the template root.

```sh
go test -count=1 ./tests/compatibility/jobs ./internal/platform/outbox/... ./tests/adoption/testdata/messaging/services/orders/internal/expiry
```

With Docker and the pinned NATS executables on PATH, run the disposable rehearsal.

```sh
go test -count=1 -tags messaging ./tests/adoption/testdata/messaging/services/orders/cmd/orders-repair
```

The first publication test sends a real request to an unread reply inbox. River must retry the exact bytes and ID and obtain the duplicate acknowledgement. The test widens the duplicate window to 30 seconds for the retry scheduler. The repair test interrupts the final claim before Work and after PubAck, ages the claim times and lets the replacement leader rescue both. It also supplies a cancelled job. Check retained stream evidence, final River rows, binding verification, unauthorized attempts and the decision journal after an interrupted transaction.

## Retiring a job kind

The [retained state checks](../messaging/river_test.go) need a local Docker daemon and run without NATS.

```sh
go test -count=1 -tags messaging -run '^TestRetainedRiverHistory$' ./tests/compatibility/messaging
```

Each case starts with one v1 review. An expiry worker without that registration must refuse leadership and leave the row untouched. With v1 registered for maintenance it can schedule and rescue across queues. A replacement v2 executor must read the v1 alias, preserve the original event ID and complete the job.

For pending and final states, compare the application and worker logins using `JobRetryTx`. The test delays cleanup of the 30-day-old completed row with a table lock so retry can win after election. This isolates what the worker credential permits. Even though `repair.Lock` rejects local work, a separate River client can retry it under the same worker login. See the [retirement procedure](../../../internal/platform/jobs/README.md#leader-policy-and-rollout).

## Orders operator procedure

1. Isolate the owner. Stop competing claims and repairs. Check the original decision and any subscriber or provider outcomes. Recover the stream's trusted history before using its evidence. Resolve a routing change through the producer owner.
2. Use the [operator configuration](../../adoption/testdata/messaging/services/orders/etc/orders-repair.yaml) with the Orders worker login and scoped recovery credentials. The fixture relies on an authorized controller mounting a trusted configuration and a private approval file. The actor must match the configured operator. The worker credential itself can change River rows. Restrict its custody separately and qualify production identity and authorization outside this fixture.
3. Give each invocation its own UUID and approve one job, event ID, terminal state and attempt. Mount the JSON file with mode 0600 or 0400. Use bounded, non-sensitive reasons and dependent outcomes. The example below illustrates a first inspection.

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

4. Run the command once with the approved file. In the isolated fixture use `go run ./tests/adoption/testdata/messaging/services/orders/cmd/orders-repair -f /run/orders-repair/operator.yaml`. The output reports the scanned range and the last matching sequence. Zero is inconclusive about expired history. Inspect `app.publication_repair` by approval ID and compare the surviving business decision. If the command fails or its reply is lost, check for a committed record and wait for any active transaction to settle before continuing.
5. After checking independent outcomes, authorize `retry` only if a repeat is safe and publication remains unconfirmed. Authorize `dispose` for a confirmed or explicitly closed obligation. Both require a new approval ID and a nonempty `dependent_outcome` describing the consequence for subscribers. Retain the journal and original job through recovery. For retries verify the original ID, confirmed publication and each required subscriber outcome independently. A disposition records ownership of the consequences and does not establish a successful delivery.
