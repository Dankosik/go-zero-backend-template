# Transactional Outbox

[Catalog](../README.md) · [Architecture and failure analysis](../../../docs/patterns/research/transactional-outbox.md) · [Delivery decision](../../../docs/decisions/005-delivery-profile.md) · [Orders](../../../examples/messaging/orders/README.md)

**Promise.** Winning state and its publication obligation (`publish_event_v1` River job) commit in one `pgx.Tx`; service owns event ID, versioned payload, and subject; relay owns JetStream delivery.

* Validate/authorize and read replay records before remote calls. Only the winning tx enqueues via `InsertTx`; roll back both on error and reconcile uncertain commits via business key (replays create no second obligation).
* Dedicated worker publishes immutable bytes with original event ID and completes only after valid JetStream `PubAck`. Crash between publish and completion can duplicate — [Inbox](../inbox/README.md) protects consumers.
* Dedicate a bounded publication queue with monitored age, apply [schema-wide rescue/retention](../../../docs/technology.md#jobs-and-delivery) on all leaders, keep exhausted/cancelled jobs until resolved, alert before storage fills (backlog survives broker outage only within capacity), and archive audits separately if needed.
* Interrupted authorization restores the attempt pre-send; post-call unconfirmed shutdown/error spends an attempt (reuse original event ID and bytes).

## Enqueue and deliver

Copy [record](record/) (package `outbox`) + [event](../event/) for producers. [relay](relay/) and [repair](repair/) stay separate so producers never import JetStream, and `outbox/record`/`outbox/repair` omit `outbox/relay`, `internal/platform/jobs`, and `go-zero/core/proc`.

### Producer API

* **`Routes.Record`:** Map approved `event.Binding` → stream via [Routes](record/routes.go); encode once post-win and call `routes.Record(ctx, tx, inserter, msg)` with [River inserter](../jobs/enqueue/client.go) (writes `app.outbox_publication` + `publish_event_v1`, zero broker deps). Roll back on error; replay recovers prior decision without calling `Record` again:

```go
_, err := routes.Record(ctx, tx, inserter, msg)
return err
```

* **`outbox.Record` / `Enqueue`:** Custom receipts ([Orders](../../../examples/messaging/orders/internal/repository/draft.go)) call `outbox.Record(ctx, tx, client, destination, msg)` (validates/copies event, keeps approved `traceparent` or captures active span, inserts `publish_event_v1`, returns `EventID`, `JobID`, `Binding[:]` to store before commit). Mutable `PublishEventV1` callers may use `Enqueue` (revalidates pre-insert).
* **v1 wire shape:** Preserves binary data (base64), SHA-256 digest, subject, event ID, timestamp spelling, header arrays (no duplicate values). `Binding` = SHA-256 of v1 JSON omitting trace — keep stable while jobs remain.

### Relay worker and attempt reasons

Register `relay.Worker` on `outbox.Queue` with bounded concurrency; both `Authorize` and `Publish` are required pre-`jobs.Run` (incomplete relay blocks registry start). `Authorize` checks stream permission + stored `Binding` (+ optional payload rules), sending nothing on failure. `Publish` sends via JetStream outside SQL and stores stream, positive sequence, and duplicate flag in `metadata.publication`. Delivery must stay replay-safe beyond broker duplicate window; concurrent workers give no per-entity ordering.

[relay/errors.go](relay/errors.go) defines 4 structural `jobs.ReasonError` sentinels (no `jobs` import):

| Sentinel | Attempt reason | Established boundary |
| --- | --- | --- |
| `ErrNotAuthorized` | `publication_not_authorized` | Auth failed/unverifiable; publisher never called. |
| `ErrUnavailable` | `publication_unavailable` | Disconnected client refused buffer or no stream responded. |
| `ErrRejected` | `publication_rejected` | Broker returned structured client error. |
| `ErrUnconfirmed` | `publication_unconfirmed` | Publisher called; acceptance unknown — reuse event ID and bytes. |

### Shared relay runner (`relay.Runner`)

[relay.Runner](relay/runner.go) (`relay.Config`, `relay.Runner`, `relay.SingleQueue`):

| Service provides | `outbox/relay` handles |
| --- | --- |
| `Owner`, `ServiceName` | Single-doc YAML (`relay.Config`), single `-f`, unknown-flag/extra-arg reject, redacted stderr |
| `Routes` (snapshotted) or custom `CheckAccess` + `Authorize` | Opt-in TLS 1.3 OTLP (`telemetry.Start`) or local safe log/trace, worker pool, `postgres.ObservePool`, startup access check **before** JetStream |
| `Register` (`relay.SingleQueue(1)` or `jobregistry.Relay` + `jobs.RegisterMaintenance`) | JetStream `Open`, `jobs.Run`, admitted-publish wait, reverse teardown (`client.Drain` → stop pool metrics → `pool.Close` → telemetry flush), `ErrDrainTimeout` preservation, safe stderr codes |

* **Startup & access check (5s):** Validates settings and snapshots routes pre-telemetry/PG; service `CheckAccess` + [jobs.CheckWorkerAccess](../jobs/client.go) share **5s** and must pass before JetStream or `jobs.Run` (same in `RunWithPublisher`, for test `*pgxpool.Pool` + mock publisher without global telemetry/logging; multi-queue workers may call `jobs.Register` directly). River v0.51.2 grants live in [River migrations](../jobs/migrate/README.md); missing grants fail `jobs.ErrAccess` (`job_access_check_failed`) pre-JetStream (SQLSTATE inspectable; CLI prints reason only; excludes retention cleanup — post-start changes/lost completion use `#investigate-a-final-claim`).
* **Exit & drain:** Bad wiring/routes/`nil` registry → `jobs.ErrRegistry` (`job_registry_invalid`); unknown retained kind → `jobs.ErrUnknownKind` (`job_kind_unregistered`, drains JetStream + closes pool without leader election); pre-admission cancel/deadline → `ctx.Err()` (`startup_canceled`/`startup_timeout`, distinct from `job_startup_failed`/`jetstream_unavailable`). Shutdown waits for admitted publishes, then drains JetStream with **1s detached budget** (`jetstream.ErrDrain` → `jetstream_drain`, exit `1`); stop-budget expiry → `jobs.ErrDrainTimeout` (`job_drain_timeout`, exit `1`, leaves pool & JetStream open).

## Service author experience

Start with [TestPublicationDecisions](../../../tests/messaging/database/platform_boundary_test.go) (winning insert → `Routes.Record`, missing-grant rollback, replay, relay registration).

* **Schema:** Follow [Jobs role plan](../jobs/README.md#enqueue-and-execute) and [River migrations](../jobs/migrate/README.md); add [record/schema.sql](record/schema.sql) (`app.outbox_publication`, `__APP__` writing login, `__OWNER__` DB owner); keep rows/readers through recovery window.
* **Relay & consumer:** Call `Runner.Main(defaultConfig)` in `cmd/relay/main.go` ([settings](../../../examples/messaging/orders/etc/orders-worker.yaml), [broker rights](../../../deploy/nats/README.md); keep synthetic IDs, `RELAY_*` barriers, shop rules in fixtures). Consumers commit [Inbox receipt](../inbox/README.md) + effect before ACK ([Audit](../../../examples/messaging/audit/internal/consumer/audit.go), [e2e](../../../tests/e2e/README.md)).
* **Callers:**
  * [Invitations](../../../examples/invitations/events/worker/relay.go) ([cmd](../../../examples/invitations/events/cmd/worker/main.go)): `producer.Routes()` + `relay.SingleQueue(1)` ([`TestInvitationRelayRunnerLifecycle`](../../../examples/invitations/integration/relay_runner_test.go)).
  * [Payments](../../../examples/payments/events/worker/relay.go) ([cmd](../../../examples/payments/events/cmd/relay/main.go), [registry](../../../examples/payments/events/jobregistry/registry.go)): `outcome.Routes()` + `jobregistry.Relay` (`payment_settle_v1`; [`TestPaymentsRelayLifecycleAndRecovery`](../../../examples/payments/integration/relay_runner_test.go)).
  * [Orders](../../../examples/messaging/orders/internal/relayworker/command.go) ([cmd](../../../examples/messaging/orders/cmd/orders-worker/main.go), [registry](../../../examples/messaging/orders/internal/jobregistry/registry.go)): custom `obligation.CheckAccess`/`Check` (`app.draft_request`) + `DraftExpiryCheck` ([`TestWorkerRecovery`](../../../examples/messaging/integration/worker_recovery_test.go), [`TestMessagingShutdown`](../../../tests/e2e/messaging_shutdown_test.go)).

## Investigate a final claim

Never routinely cancel required publications (job may be unrun or observed). Stop competing repairs and exclude earlier claimants:

1. **Inspect outside SQL:** [repair.LoadPublication](repair/repair.go) reads job ID, state, attempt; verify event ID, destination, producer decision ([Invitations](../../../examples/invitations/events/repair/repair.go), [Orders](../../../examples/messaging/orders/internal/repaircmd/repair.go)). Compare stream via `repair.Inspect` (needs small stable interval, trusted generation, exact read access; missing record, conflict, or moving interval blocks auto-action; accepted seq `0` = no match in surviving range — check archives/subscribers/effects separately).
2. **Lock & match in tx:** `repair.Lock` rechecks exhausted job; pass unchanged inspection result to `Case.Matches` before review/disposition (verifies job, `pub.Binding()`, stream creation time, seq bounds, accepted seq; journal fields alone never authorize; re-inspect post-restart).
3. **Retry or dispose:** Revalidate decision, prior dispositions, approval, prior confirmation under lock. Retry calls `Case.Retry` on same tx + saves authorization/evidence before commit (repeats `Matches`, rejects prior confirmation or positive accepted seq, delegates `JobRetryTx` postconditions/savepoint rollback to [jobs/repair](../jobs/repair/retry.go) — copy `internal/platform/jobs/repair` alongside `internal/platform/outbox/repair`). Disposition records affected dependents and keeps original job.

`repair.ErrIneligible` = missing eligible job, undecodable args, or failed eligibility; query/lock-timeout/tx errors retain cause. Roll back on error, inspect decision journal on lost commit, omit DB diagnostics from CLI output, keep readers/registries deployed until resolved. Rehearsal: [tests/compatibility/jobs](../../../tests/compatibility/jobs/README.md) (access control, archival, approval policy stay with owner).
