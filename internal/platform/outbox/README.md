# Transactional Outbox

[Catalog](../README.md) · [Architecture and failure analysis](../../../docs/patterns/research/transactional-outbox.md) · [Delivery decision](../../../docs/decisions/005-delivery-profile.md) · [Orders](../../../examples/messaging/orders/README.md)

**Promise.** A winning business write and its publication obligation commit together. A River job stores that obligation. The service supplies a stable event identity, versioned payload and subject. The relay owns delivery.

1. Validate and authorize the operation. Read any replay record before calling a remote dependency.
2. Write the new state in a PostgreSQL transaction. Only the transaction that creates the state enqueues the event through River InsertTx on that same handle.
3. Roll back both writes on an enqueue failure. Reconcile an uncertain commit using the original business key. A replay creates no second obligation.
4. A dedicated worker publishes immutable data using the original event ID. Complete only after a valid JetStream publication acknowledgement.
5. Retry uncertain publication with the same ID. A crash between publication and job completion can send the message twice. The [Inbox](../inbox/README.md) protects the consumer.

Use a separate publication queue with bounded capacity and monitored age. Apply [schema-wide rescue and retention](../../../docs/technology.md#jobs-and-delivery) on all eligible leaders. Preserve exhausted and cancelled jobs until an operator resolves them. Prevent accidental cancellation and alert before storage exhaustion. A worker backlog can survive broker downtime only within that capacity. Keep an audit archive separately when required.

An interrupted authorization can return the attempt to River before sending. Once the relay calls the publisher, a missing confirmation consumes an attempt even during shutdown. The broker may have accepted the message. Keep the same publication identity on retry.

## Enqueue and deliver

Copy [record](record/) and [event](../event/) for the producer. The Go package in `record` is named `outbox`. The [relay](relay/) worker and [repair](repair/) command use separate packages so a producer can record its obligation without importing JetStream.

Set both `Authorize` and `Publish` before calling `jobs.Run`. An incomplete relay prevents the registry from starting, including other queues in that process.

Call `outbox.Record(ctx, tx, client, destination, msg)` on the winning transaction. Pass the existing River inserter, the stream name and an encoded event with the producer's approved headers. The producer needs only PostgreSQL. Record validates and copies the event, keeps an approved traceparent or captures the active span when absent, and inserts one `publish_event_v1` job. Store the returned `EventID`, `JobID` and `Binding[:]` with the decision before committing. Return any error to the transaction owner for rollback.

The v1 argument preserves original binary data as base64, its SHA-256 digest, subject, event ID, timestamp spelling and header arrays. Duplicate attribute values are invalid. The binding is SHA-256 over the v1 JSON encoding with the trace field omitted. Keep that representation stable while retained jobs exist. Existing callers with a mutable `PublishEventV1` can still use `Enqueue`, which revalidates the argument before insertion.

The worker registers `relay.Worker` on `outbox.Queue` with bounded concurrency. Its required `Authorize` callback checks the original stream's current permission and the binding in the owner's decision. The owner may also check producer-specific payload rules. If any check fails the worker sends nothing. Supply the platform JetStream client's `Publish` method. The relay sends outside SQL and retains the stream, positive sequence and duplicate flag in River metadata (`metadata.publication`) on confirmation. The delivery must still be safe to repeat across process loss and beyond the broker duplicate window. Concurrent workers provide no per-entity ordering.

[relay/errors.go](relay/errors.go) owns the relay attempt reason sentinels (`ErrNotAuthorized` -> `publication_not_authorized`, `ErrUnavailable` -> `publication_unavailable`, `ErrRejected` -> `publication_rejected`, `ErrUnconfirmed` -> `publication_unconfirmed`), implementing `jobs.ReasonError` structurally so `internal/platform/jobs` stays independent of `outbox/relay` and NATS. Keep `outbox/record` and `outbox/repair` free of `outbox/relay`, `internal/platform/jobs` and `go-zero/core/proc` so API producers and one-shot repair commands never pull in relay startup or server signal handling.

| Attempt reason | What the relay established |
| --- | --- |
| `publication_not_authorized` | Authorization failed or could not be verified. The publisher was never called. |
| `publication_unavailable` | The disconnected client refused to buffer the message or no stream responded to the request. |
| `publication_rejected` | The broker returned a structured client error for this publish. |
| `publication_unconfirmed` | The publisher was called and acceptance remains unknown. Inspect retained evidence and reuse the original event ID and bytes. |

## Shared relay process lifecycle

Use [relay.Runner](relay/runner.go) (`relay.Config`, `relay.Runner`, `relay.SingleQueue`) in `internal/platform/outbox/relay` to assemble an Outbox relay process without rebuilding startup, resource ordering, telemetry or shutdown handling in each service.

| Provided by the service | Handled once by `outbox/relay` |
| --- | --- |
| `Owner`, `ServiceName` | Strict single-document YAML loading (`relay.Config`), single `-f` flag parsing, extra-argument and unknown-flag rejection with redacted stderr output |
| `Routes` (`outbox.Routes`, snapshotted on entry) **or** custom `CheckAccess` + `Authorize` callbacks for service-owned receipt tables | Opt-in TLS 1.3 OTLP telemetry (`telemetry.Start`) or local safe logging/tracing when omitted, worker pool creation, `postgres.ObservePool` metrics and startup permission check **before** opening JetStream |
| `Register` (`func(*relay.Worker) *jobs.Registry`), e.g. `relay.SingleQueue(1)` or a service `jobregistry.Relay` that registers sibling kinds via `jobs.RegisterMaintenance` | JetStream `Open`, River execution (`jobs.Run`), graceful wait for admitted publishes, reverse-order teardown (`client.Drain` -> stop pool metrics -> `pool.Close` -> telemetry flush), `jobs.ErrDrainTimeout` active-resource preservation and safe stderr classification |

`relay.Runner.Run` validates the settings and snapshots the routes before starting telemetry or opening PostgreSQL. The service's `CheckAccess` and [jobs.CheckWorkerAccess](../jobs/client.go) share a five-second budget. Both must succeed before the relay opens JetStream, builds the registry and calls `jobs.Run`. The same checks precede registration in `RunWithPublisher`.

The [worker role](../../../examples/invitations/events/migrations/00003_river.sql) needs `SELECT` on `app.river_job`. River 0.51.2 claims work with `JobGetAvailable`, which updates `state`, `attempt`, `attempted_at` and `attempted_by`. Its `JobSetStateIfRunningMany` also needs to update `errors`, `finalized_at`, `metadata` and `scheduled_at`. Missing a completion grant can strand a job after the broker accepts it.

River registers its queue using `INSERT ... ON CONFLICT DO UPDATE ... RETURNING *` on `app.river_queue`. To reschedule retries it must also elect and renew a leader, remove expired leases in `app.river_leader` and execute `app.river_job_state_in_bitmask`. Check these statements when upgrading River. The startup check covers these grants at the time of the query. It excludes retention cleanup. Changes after startup and a lost completion still require the [recovery procedure](#investigate-a-final-claim).

- Missing publication, queue, claim, completion or scheduling grants fail with `jobs.ErrAccess` (`job_access_check_failed`) **before** opening JetStream, closing the pool with zero jobs claimed and zero broker connections. When PostgreSQL returns an error, the caller can inspect its SQLSTATE. The command prints only the startup reason.
- Invalid runner wiring, empty or malformed routes, or a `nil` registry fail closed with `jobs.ErrRegistry` (`job_registry_invalid`). Unknown retained River job kinds fail closed with `jobs.ErrUnknownKind` (`job_kind_unregistered`), draining JetStream and closing the pool without electing a leader.
- Caller cancellation or deadline expiry before admission returns `ctx.Err()` (`startup_canceled` / `startup_timeout`), releasing opened resources cleanly and staying distinct from dependency failures (`job_startup_failed`, `jetstream_unavailable`).
- Graceful shutdown waits for admitted publishes to finish before draining JetStream (1-second detached budget), unregistering pool metrics, closing the pool and flushing telemetry. A failed or timed-out broker drain returns `jetstream.ErrDrain` (`jetstream_drain`, exit `1`) without collapsing into `job_startup_failed` or `startup_timeout`.
- If River's stop budget expires (`jobs.ErrDrainTimeout`), `Run` returns `jobs.ErrDrainTimeout` (`job_drain_timeout`, exit `1`) without closing the PostgreSQL pool or JetStream client while a handler may still be running.
- Integration tests that own `*pgxpool.Pool` and inject a custom publisher can call `Runner.RunWithPublisher(ctx, pool, publish)` without reconfiguring global telemetry or logging. Services that compose a multi-queue worker alongside custom non-outbox queues can still register `relay.Worker` directly with `jobs.Register`.

Reference callers and checks:

- [Invitations relay](../../../examples/invitations/events/worker/relay.go) ([command](../../../examples/invitations/events/cmd/worker/main.go)) uses `Routes` (`producer.Routes()`) and `relay.SingleQueue(1)`. See [`TestInvitationRelayRunnerLifecycle`](../../../examples/invitations/integration/relay_runner_test.go).
- [Payments relay](../../../examples/payments/events/worker/relay.go) ([command](../../../examples/payments/events/cmd/relay/main.go), [registry](../../../examples/payments/events/jobregistry/registry.go)) uses `Routes` (`outcome.Routes()`) and `jobregistry.Relay` so the relay maintains retained `payment_settle_v1` jobs during leader changes without running the payment charge worker. See [`TestPaymentsRelayLifecycleAndRecovery`](../../../examples/payments/integration/relay_runner_test.go).
- [Orders relay](../../../examples/messaging/orders/internal/relayworker/command.go) ([command](../../../examples/messaging/orders/cmd/orders-worker/main.go), [registry](../../../examples/messaging/orders/internal/jobregistry/registry.go)) uses custom `obligation.CheckAccess` / `obligation.Check` against `app.draft_request` and registers `DraftExpiryCheck` for maintenance. See [`TestWorkerRecovery`](../../../examples/messaging/integration/worker_recovery_test.go) and [`TestMessagingShutdown`](../../../tests/e2e/messaging_shutdown_test.go).

## Service author experience

Start with [TestPublicationDecisions](../../../tests/e2e/publication_test.go). Follow `save` from the winning insert through `Routes.Record`, then the missing-grant rollback, replay and relay registration. The same check exercises an API producer and a consuming worker that publishes a follow-up.

**Writer.** Supply the product's versioned event, stable ID and [Routes](record/routes.go) map from each approved `event.Binding` to its stream. Encode each event once after winning the business write. Pass the same pgx transaction and [River inserter](../jobs/enqueue/client.go). The API needs no broker client or credentials.

```go
_, err := routes.Record(ctx, tx, inserter, msg)
return err
```

Roll back on any error. A replay must recover the prior decision without calling Record again.

**Schema.** Follow the [Jobs role plan and migration order](../jobs/README.md#enqueue-and-execute). `Routes.Record` inserts one row in `app.outbox_publication` per job. Add the [schema](record/schema.sql) to the owner's migrations with `__APP__` set to the writing login (app or worker) and `__OWNER__` to the database owner name. Keep the decision rows and readers through the retry and recovery window. If the owner stores the binding on a custom receipt, follow [Orders](../../../examples/messaging/orders/internal/repository/draft.go) for the [lower-level writer](#enqueue-and-deliver) and supply the corresponding authorization check.

**Relay.** Wire a [relay.Runner](relay/runner.go) with `Owner`, `ServiceName`, `Routes` (or custom `CheckAccess`/`Authorize`) and `Register`, then call `Main(defaultConfig)` from `cmd/relay/main.go`. For process wiring see [Invitations](../../../examples/invitations/events/worker/relay.go), [Payments](../../../examples/payments/events/worker/relay.go), [Orders](../../../examples/messaging/orders/internal/relayworker/command.go), [settings](../../../examples/messaging/orders/etc/orders-worker.yaml) and [broker rights](../../../deploy/nats/README.md). Leave synthetic identities, `RELAY_*` barriers and shop rules in the fixture.

**Subscriber.** Broker confirmation alone cannot establish the consumer's effect. Follow [Audit](../../../examples/messaging/audit/internal/consumer/audit.go) to commit the [Inbox receipt](../inbox/README.md) and effect before ACK. Exercise [interruption and redelivery](../../../tests/e2e/README.md).

## Investigate a final claim

Do not routinely cancel required publications. A discarded or cancelled job can represent work that never ran or a publication already observed by subscribers. Stop competing repairs and exclude earlier claimants. Use [repair.LoadPublication](repair/repair.go) to read the expected job ID, state and attempt. Verify the event ID, destination and producer's decision in the owning service, as in [Invitations](../../../examples/invitations/events/repair/repair.go) and [Orders](../../../examples/messaging/orders/internal/repaircmd/repair.go). Compare retained history with `repair.Inspect` outside SQL. This small-stream procedure requires a stable interval, a trusted stream generation and exact read access. An unavailable record, conflicting content or moving interval prevents automatic action. An accepted sequence of zero means that the surviving range contains no match. Check archives, subscriber outcomes and any external consequences separately.

Under the owner transaction use `repair.Lock` to recheck the same exhausted job. Pass the successful inspection result unchanged to `Case.Matches` before recording a review or disposition. It checks the locked job and its `pub.Binding()` against the inspected publication, stream creation time, sequence bounds and accepted sequence. Journal fields alone cannot authorize a repair. After restarting, inspect the stream again outside SQL.

Revalidate the decision, previous dispositions, operator approval and any prior confirmation under the lock. For an eligible retry, call the locked case's `Retry` on the same transaction and save the authorization and evidence before committing. `Retry` repeats the match check, refuses prior confirmation or a positive accepted sequence, and delegates `JobRetryTx` postconditions and savepoint rollback to [jobs/repair](../jobs/repair/retry.go) (copy `internal/platform/jobs/repair` alongside `internal/platform/outbox/repair` when adopting publication repair) so a post-call violation never mutates `app.river_job` in the caller's transaction. For disposition, record affected dependents and keep the original job. A lost commit reply requires inspection of the decision journal before another intervention. Keep the approved reader and worker registry deployed until every retained obligation can be resolved.

`repair.ErrIneligible` indicates a missing eligible job, undecodable job arguments or a failed eligibility condition. A failed query, lock timeout or transaction error retains its cause for the caller. Roll back failed work and inspect the decision journal before a new attempt. Keep database diagnostics out of the public command output.

The [disposable rehearsal](../../../tests/compatibility/jobs/README.md) includes the Orders decision journal and one-shot repair command. Production access control, archival and approval policy remain with the owner.
