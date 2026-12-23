# Transactional Inbox

[Catalog](../README.md) · [Transactional Inbox study](../../../docs/patterns/research/transactional-inbox.md) · [Subscription contract](../jetstream/README.md) · [Audit](../../../examples/messaging/audit/README.md)

**Promise.** A logical consumer applies the same event at most once to its local PostgreSQL state while its deduplication record is retained. The transport can deliver it many times.

## Local transaction

Copy [consume](consume/) (`package inbox`) for transactional Inbox handling without process configuration, `core/proc` signal handling, telemetry setup, or broker connection startup. Add the [ledger and quarantine schema](consume/schema.sql) to the owner's migration history. Replace `__OWNER__` with the database owner name and add the product’s own effect tables, as in [Audit](../../../examples/messaging/audit/migrations/00001_audit.sql). Keep applied migrations immutable. Add [runner](runner/) only to long-running JetStream subscriber processes, and add [reconcile](reconcile/) and [redrive](redrive/) separately to one-shot recovery commands (recovery commands must not import `runner`).

Call [NewSubscriber](consume/ready.go) with the worker pool under the startup deadline. It checks read and insert access to both tables and the two column updates used by the quarantine upsert, returning `ErrAccess` when permissions are missing and preserving `ctx.Err()` when canceled. Check service-owned effects and follow-ups separately under the same startup deadline — [CheckAccess](consume/ready.go) executes a single-row boolean privilege query (such as `SELECT has_table_privilege(...)` / `has_column_privilege(...)`), returning `ErrAccess` when the result is `false` or PostgreSQL raises SQLSTATE `42501`, and preserving `ctx.Err()` on cancellation. If the check fails, restore access before consuming another delivery attempt.

Bind a pre-provisioned durable with `jetstream.Client.Bind`. Supply a stable logical name shared by every replica and a stream generation agreed with the recovery operator.

## Shared subscriber process lifecycle

Copy [runner](runner/) (`package runner`) alongside [consume](consume/) to assemble a long-running JetStream subscriber command. A service supplies only its own contract and local effects in `runner.Subscriber`:

| Provided by the service | Handled once by `inbox/runner` |
| --- | --- |
| `Owner`, `ServiceName`, `Stream`, `Subject` | Strict single-document YAML loading (`runner.Config`), `-f` flag, extra-argument rejection and trimmed `LogicalConsumer`/`Durable`/`Generation` checks |
| `CheckAccess(ctx, pool)` for service-owned tables | Telemetry startup, worker pool creation, pool metrics registration (`ObservePool`), Inbox permission checks and service access checks **before** opening JetStream |
| `Apply(logicalConsumer)` returning `inbox.Apply` (contract decoding, principal/authority binding, conflict mapping and local SQL effect) | JetStream `Open` and `Bind` with `inbox.HandlerBudget`, ready/stopping/drained lifecycle signals, signal handling (`local.WorkerContext` + `proc.AddWrapUpListener`), reverse-order unwind on partial startup or shutdown and safe stderr failure classification |

`runner.Subscriber.Run` executes startup in fixed order: validate spec and config -> build `Apply` -> check cancellation -> start telemetry -> open worker pool and observe metrics -> verify Inbox grants (`inbox.NewSubscriber`) -> verify service grants (`CheckAccess`) -> open JetStream -> bind durable consumer -> check cancellation -> log `<service>_ready` -> run `inbox.Subscriber.Run`.

- Missing database permissions fail before opening JetStream, closing the pool with zero consumer pulls (`ErrAccess`).
- Missing or drifted consumers fail before pulling, draining JetStream and closing the pool (`jetstream.ErrUnavailable` / `jetstream.ErrConsumer`).
- If the caller cancels startup or its deadline expires, `Run` returns the caller's `ctx.Err()` and releases opened resources. The command reports `startup_canceled` or `startup_timeout` and exits with status 1. When the caller is still active, a failed JetStream consumer lookup, including expiry of the internal bind budget, returns `jetstream.ErrUnavailable`.
- Stop after startup waits for any admitted delivery to finish committing and sending `DoubleAck`/`Term`/`NakWithDelay` before draining JetStream, unregistering pool metrics, closing the pool and flushing telemetry (`<service>_drained`, exit `0`). A broken broker drain returns `jetstream.ErrDrain` (exit `1`).

See [Audit](../../../examples/messaging/audit/cmd/audit/main.go), [Event Mail](../../../examples/invitations/events/mail/cmd/subscriber/main.go) and [Inventory](../../../examples/inventory/events/cmd/subscriber/main.go) for the three reference commands, and [`TestSubscriberRunnerLifecycle`](../../../examples/messaging/audit/integration/consumer/runner_test.go) for real PostgreSQL and JetStream verification.

1. Pass `inbox.Handle(decode, effect)` to [subscriber.Run](consume/subscriber.go). The decoder validates the trusted subject, producer binding and payload. Return `ErrInvalid` or `ErrIncompatible` for permanently malformed data or unsupported contracts.
2. The handler calls [ApplyTx](consume/inbox.go) with the decoded identity. It attempts `INSERT … ON CONFLICT DO NOTHING` on the unique pair `(logical_consumer, event_id)`. On a new pair, perform the business mutation and any mandatory [Outbox](../outbox/README.md) enqueue on the supplied transaction. Verify expected row counts and return every failure.
3. If another transaction won, the next statement sees the committed receipt at Read Committed. Compare the subject, immutable attributes including the original `ce-time` spelling, and SHA-256 of the original bytes. A match skips the mutation. Delivery coordinates and trace context may change.
4. The subscriber calls [Process](consume/process.go) and selects the broker action from its result. Leave commit, rollback, quarantine and acknowledgements to the subscriber.

For an operation that can park a revision gap, pass an explicit transactional function to `subscriber.Run`. [Projection](../../../examples/messaging/projection/projection.go) persists the full pending delivery before returning success and calls `ApplyTx` only when the predecessor exists. Applying the ordinary handler to a missing predecessor would record a completed receipt too soon.

| Observed outcome | Broker action |
| --- | --- |
| Commit confirmed, including a verified duplicate | Bounded `DoubleAck`. A lost reply leaves the effect intact. |
| Known failure with attempts remaining | `NakWithDelay` uses the current delivery's BackOff interval, repeating the last entry or falling back to AckWait. Jitter shortens the delay by up to 10% while preserving the handler budget. |
| Invalid, incompatible or conflicting event, or failure on the final delivery | Roll back the failed application. [Capture](consume/quarantine.go) the original in a new transaction and send `Term` only after a confirmed commit. |
| Unknown application or capture commit | No acknowledgement. Check the original identity on redelivery or during [reconciliation](reconcile/README.md). |
| Handler panic | Roll back open work, return a classified error and leave the delivery recoverable. |

Preserve every exposed header spelling and value, including repeats, in the reversible header encoding. Malformed input can have a null event ID. The quarantine key uses logical consumer, stream, generation and stream sequence. A repeated capture checks the original evidence before updating observation time and count. A different body at the same coordinates requires investigation. Inspect and repair through the affected subscriber. A public republish could wake other consumers.

For read-only reconciliation, `Match` and `MatchQuarantine` also accept the worker pool. A read outside the transaction cannot authorize a write. Recheck the evidence inside the transaction that will capture the delivery.

The [recovery schema](../../../examples/messaging/audit/migrations/00002_redrive.sql) permits one unfinished attempt per quarantine case. A requested, uncertain or successfully redriven case must retain its attempt ID. Investigation and discard can retain the last ID. The operator still locks the case and verifies the recorded decision before changing its state. When adopting these rules in an existing database, inspect open attempts and append a migration to the owner's history.

## Shutdown and retention

Each loop owns one pull, bounded by one message, the durable byte limit and the shorter of one second and `MaxRequestExpires`. There is no prefetch queue. Cancellation stops new pulls. The final cancellation check admits a delivery on the same goroutine that owns the loop. The handler then has up to 1.5 seconds of the two-second delivery budget, leaving time for acknowledgement. The caller waits for `Run`, drains the broker through actual connection closure and then closes the database pool. A forced exit can strand a final attempt. Schedule reconciliation independently within the retained stream window.

Retain receipts through all supported replay, restore and delayed-delivery windows. Protect stored content and limit access to the owner and authorized operators. Retain unresolved copies even after the broker record expires.

A new consumer name deliberately opens a new processing history. Treat that change as a data migration. For external effects, use provider idempotency and reconciliation. The local ledger alone cannot make a remote charge atomic.

The [Audit fixture](../../../examples/messaging/audit/README.md) exercises simultaneous duplicates, rollback, physical evidence conflicts, lost replies and actual broker redelivery.
