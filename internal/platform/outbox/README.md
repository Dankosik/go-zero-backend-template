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

[relay/errors.go](relay/errors.go) owns the relay attempt reason sentinels (`ErrNotAuthorized` -> `publication_not_authorized`, `ErrUnavailable` -> `publication_unavailable`, `ErrRejected` -> `publication_rejected`, `ErrUnconfirmed` -> `publication_unconfirmed`), implementing `jobs.ReasonError` structurally without importing `internal/platform/jobs`:

| Attempt reason | What the relay established |
| --- | --- |
| `publication_not_authorized` | Authorization failed or could not be verified. The publisher was never called. |
| `publication_unavailable` | The disconnected client refused to buffer the message or no stream responded to the request. |
| `publication_rejected` | The broker returned a structured client error for this publish. |
| `publication_unconfirmed` | The publisher was called and acceptance remains unknown. Inspect retained evidence and reuse the original event ID and bytes. |

## Service author experience

Start with [TestPublicationDecisions](../../../tests/e2e/publication_test.go). Follow `save` from the winning insert through `Routes.Record`, then the missing-grant rollback, replay and relay registration. The same check exercises an API producer and a consuming worker that publishes a follow-up.

**Writer.** Supply the product's versioned event, stable ID and [Routes](record/routes.go) map from each approved `event.Binding` to its stream. Encode each event once after winning the business write. Pass the same pgx transaction and [River inserter](../jobs/enqueue/client.go). The API needs no broker client or credentials.

```go
_, err := routes.Record(ctx, tx, inserter, msg)
return err
```

Roll back on any error. A replay must recover the prior decision without calling Record again.

**Schema.** Follow the [Jobs role plan and migration order](../jobs/README.md#enqueue-and-execute). `Routes.Record` inserts one row in `app.outbox_publication` per job. Add the [schema](record/schema.sql) to the owner's migrations with `__APP__` set to the writing login (app or worker) and `__OWNER__` to the database owner name. Keep the decision rows and readers through the retry and recovery window. If the owner stores the binding on a custom receipt, follow [Orders](../../../examples/messaging/orders/internal/repository/draft.go) for the [lower-level writer](#enqueue-and-deliver) and supply the corresponding authorization check.

**Relay.** With the worker login check `routes.CheckAccess(ctx, pool)` before starting River. In `relay.Worker.Authorize`, call `routes.Authorize(ctx, pool, jobID, pub)` before each send. For process wiring see the [registry](../../../examples/messaging/orders/internal/jobregistry/registry.go), [command](../../../examples/messaging/orders/cmd/orders-worker/main.go), [settings](../../../examples/messaging/orders/etc/orders-worker.yaml) and [broker rights](../../../deploy/nats/README.md). Leave synthetic identities, `RELAY_*` barriers and shop rules in the fixture.

**Subscriber.** Broker confirmation alone cannot establish the consumer's effect. Follow [Audit](../../../examples/messaging/audit/internal/consumer/audit.go) to commit the [Inbox receipt](../inbox/README.md) and effect before ACK. Exercise [interruption and redelivery](../../../tests/e2e/README.md).

## Investigate a final claim

Do not routinely cancel required publications. A discarded or cancelled job can represent work that never ran or a publication already observed by subscribers. Stop competing repairs and exclude earlier claimants. Use [repair.LoadPublication](repair/repair.go) to read the expected job ID, state and attempt. Verify the event ID, destination and producer's decision in the owning service, as in [Invitations](../../../examples/invitations/events/repair/repair.go) and [Orders](../../../examples/messaging/orders/internal/repaircmd/repair.go). Compare retained history with `repair.Inspect` outside SQL. This small-stream procedure requires a stable interval, a trusted stream generation and exact read access. An unavailable record, conflicting content or moving interval prevents automatic action. An accepted sequence of zero means that the surviving range contains no match. Check archives, subscriber outcomes and any external consequences separately.

Under the owner transaction use `repair.Lock` to recheck the same exhausted job. Pass the successful inspection result unchanged to `Case.Matches` before recording a review or disposition. It checks the locked job and its `pub.Binding()` against the inspected publication, stream creation time, sequence bounds and accepted sequence. Journal fields alone cannot authorize a repair. After restarting, inspect the stream again outside SQL.

Revalidate the decision, previous dispositions, operator approval and any prior confirmation under the lock. For an eligible retry, call the locked case's `Retry` on the same transaction and save the authorization and evidence before committing. `Retry` repeats the match check, refuses prior confirmation or a positive accepted sequence, and delegates `JobRetryTx` postconditions and savepoint rollback to [jobs/repair](../jobs/repair/retry.go) (copy `internal/platform/jobs/repair` alongside `internal/platform/outbox/repair` when adopting publication repair) so a post-call violation never mutates `app.river_job` in the caller's transaction. For disposition, record affected dependents and keep the original job. A lost commit reply requires inspection of the decision journal before another intervention. Keep the approved reader and worker registry deployed until every retained obligation can be resolved.

`repair.ErrIneligible` indicates a missing eligible job, undecodable job arguments or a failed eligibility condition. A failed query, lock timeout or transaction error retains its cause for the caller. Roll back failed work and inspect the decision journal before a new attempt. Keep database diagnostics out of the public command output.

The [disposable rehearsal](../../../tests/compatibility/jobs/README.md) includes the Orders decision journal and one-shot repair command. Production access control, archival and approval policy remain with the owner.
