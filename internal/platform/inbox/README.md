# Transactional Inbox

[Catalog](../README.md) · [Delivery](../../../docs/architecture/messaging/delivery.md) · [Recovery](../../../docs/architecture/messaging/recovery.md) · [Subscription contract](../jetstream/README.md) · [Audit](../../../examples/messaging/audit/README.md)

**Promise.** Applies each event at most once per logical consumer to local PostgreSQL state while its deduplication record is retained, despite duplicate deliveries.

## Packages and schema

* [consume](consume/) (`package inbox`): transactional Inbox logic without process config, `core/proc` signals, telemetry, or broker startup. Add [consume/schema.sql](consume/schema.sql) (replace `__OWNER__` with DB owner; add effect tables as in [Audit](../../../examples/messaging/audit/migrations/00001_audit.sql); applied migrations stay immutable).
* [runner](runner/) (`package runner`): long-running JetStream subscribers only.
* [reconcile](reconcile/) and [redrive](redrive/): one-shot recovery commands only (must not import `runner`).

## Subscriber lifecycle (`inbox/runner`)

Service supplies `Owner`, `ServiceName`, `Stream`, `Subject`, `CheckAccess(ctx, pool)` (service tables), and `Apply(logicalConsumer)` returning `inbox.Apply` (decode, principal/authority binding, conflict mapping, local SQL). `runner` handles strict single-doc YAML (`runner.Config`), `-f`, extra-arg rejection, trimmed `LogicalConsumer`/`Durable`/`Generation`, telemetry, pool + `ObservePool`, `inbox.HandlerBudget`, signals (`local.WorkerContext` + `proc.AddWrapUpListener`), reverse-order unwind, and safe stderr classification.

**Startup (`runner.Subscriber.Run`):** 1. Validate spec/config → 2. Build `Apply` → 3. Check cancel → 4. Start telemetry → 5. Open pool + `ObservePool` → 6. Verify Inbox grants (`inbox.NewSubscriber`) → 7. Verify service grants (`CheckAccess`) → 8. Open JetStream → 9. Bind durable (`jetstream.Client.Bind`, shared logical name + agreed generation) → 10. Check cancel → 11. Log `<service>_ready` + run `inbox.Subscriber.Run`.

* **Grants (pre-JetStream):** [NewSubscriber](consume/ready.go) checks read/insert on both Inbox tables + 2 quarantine-upsert column updates; [CheckAccess](consume/ready.go) runs a single-row boolean privilege query (`has_table_privilege`/`has_column_privilege`). Missing grants or SQLSTATE `42501` → `ErrAccess` (closes pool, 0 pulls; restore grants first); cancel preserves `ctx.Err()`.
* **Startup/broker errors:** Missing/drifted consumer drains JetStream and closes pool pre-pull (`jetstream.ErrUnavailable` / `jetstream.ErrConsumer`; active caller lookup failure or expired bind budget → `jetstream.ErrUnavailable`). Caller cancel/deadline unwinds, returns `ctx.Err()`, logs `startup_canceled` / `startup_timeout`, exits `1`.
* **Graceful stop:** Finishes admitted delivery (`DoubleAck`/`Term`/`NakWithDelay`), then drains JetStream, unregisters pool metrics, closes pool, flushes telemetry (`<service>_drained`, exit `0`; broken drain → `jetstream.ErrDrain`, exit `1`).
* **References:** [Audit](../../../examples/messaging/audit/cmd/audit/main.go), [Event Mail](../../../examples/invitations/events/mail/cmd/subscriber/main.go), [Inventory](../../../examples/inventory/events/cmd/subscriber/main.go), [`TestSubscriberRunnerLifecycle`](../../../examples/messaging/audit/integration/consumer/runner_test.go).

## Delivery pipeline

1. Pass `inbox.Handle(decode, effect)` to [subscriber.Run](consume/subscriber.go); decoder checks subject, binding, payload (`ErrInvalid` / `ErrIncompatible` for permanent/unsupported errors).
2. [ApplyTx](consume/inbox.go) runs `INSERT … ON CONFLICT DO NOTHING` on `(logical_consumer, event_id)`; winner runs business SQL + mandatory [Outbox](../outbox/README.md) enqueue in the same TX (check row counts, return all errors).
3. On conflict, next Read Committed statement verifies subject, immutable attributes (including original `ce-time` spelling), and SHA-256 of bytes (coordinates/trace excluded); match skips mutation.
4. [Process](consume/process.go) drives broker actions (commit, rollback, quarantine, ACK stay with subscriber). For revision gaps, pass an explicit TX function ([Projection](../../../examples/messaging/projection/projection.go) stores pending delivery first and calls `ApplyTx` once predecessor exists).

| Outcome | Broker action |
| --- | --- |
| Commit confirmed (incl. verified duplicate) | Bounded `DoubleAck` (lost reply preserves effect). |
| Known failure, attempts left | `NakWithDelay` from `BackOff` (repeats last or falls back to `AckWait`), up to 10% shorter jitter keeping handler budget. |
| `ErrInvalid`, `ErrIncompatible`, conflict, final failure | Roll back TX; [Capture](consume/quarantine.go) original in new TX; `Term` only after confirmed commit. |
| Unknown apply/capture commit | No ACK; verify identity on redelivery or [reconciliation](reconcile/README.md). |
| Handler panic | Roll back, return classified error, leave recoverable. |

## Quarantine, pull bounds, and retention

* **Quarantine:** Reversible header encoding preserves every spelling/repeat; malformed input allows `NULL` event ID. Key: `(logical_consumer, stream, generation, stream_sequence)`. Repeated capture verifies original evidence before updating time/count; body mismatch needs investigation. Repair via affected subscriber (public republish wakes others). Read-only `Match`/`MatchQuarantine` accept worker pool; recheck inside capturing TX before writing.
* **Recovery 1-attempt rule:** [00002_redrive.sql](../../../examples/messaging/audit/migrations/00002_redrive.sql) permits ≤ 1 unfinished attempt per case; requested/uncertain/redriven retain attempt ID (investigation/discard may keep last ID); operator locks case and verifies decision before transitions (existing DBs: inspect open attempts, append migration).
* **Pull bounds & shutdown:** One pull per loop, no prefetch: `1` msg, durable byte limit, timeout `min(1s, MaxRequestExpires)`. Cancel stops new pulls; final cancel check admits on loop goroutine. Handler gets `1.5s` of `2s` budget (ACK headroom). Wait `Run`, drain broker through closure, close pool (forced exit can strand final attempt).
* **Retention:** Reconcile within stream retention; retain receipts across replay/restore/delayed windows and unresolved quarantine past broker expiry; restrict access to owner/operators. New consumer name starts new history (data migration). External effects need provider idempotency/reconciliation. See [Audit](../../../examples/messaging/audit/README.md).
