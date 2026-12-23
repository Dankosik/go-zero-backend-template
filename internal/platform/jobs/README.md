# Durable local jobs

Use a periodic loop for a harmless read when missing a tick is acceptable. Wait after each completed call. For a required action, save the operation identity, expected state and deadline in the owner's database. Each replica of the durable worker can run River maintenance.

## Enqueue and execute

Follow [Extend and Schedule](../../../examples/messaging/orders/internal/expiry/schedule.go) from the conditional update to `InsertTx`. The [expiry check](../../../examples/messaging/orders/internal/expiryworker/README.md) exercises rollback, restart and cancellation with PostgreSQL alone. Supply your own effect, arguments and rule for obsolete work. A local job needs no broker settings, Outbox or Inbox.

**Prepare the database.** Declare the owner, roles and River hook in the [migration command](../../../examples/messaging/orders/cmd/migrate/main.go). Choose the tested grants for [app and worker](../../../examples/messaging/orders/migrations/00002_river.sql) when the API enqueues or [worker alone](../../../examples/messaging/projection/migrations/00002_river.sql) when only a worker owns the database. Adapt the grants to the owner's logins in the next `NNNNN_river.sql`. Preserve all earlier migrations.

Pass [jobsmigrate.River{}](migrate/river.go) to the [PostgreSQL migrator](../postgres/migrate/). Under the migration login apply native River versions before dependent Goose SQL. Check effective grants before enabling workers. See the [role and migration tests](../../../tests/messaging/database/database_test.go) and [how to run them](../../../tests/messaging.md). Serving processes never migrate.

For a standalone local Resend mail worker, copy the [Invitations command](../../../examples/invitations/jobs/cmd/worker/) wired to [resendworker.Local](../mail/resendworker/worker.go) with the application's source access check and `PrepareTx` function. For a custom worker or multi-queue registry, use [jobs.Main](command.go) for PostgreSQL-only worker settings or [jobs.MainWith](command.go) for typed worker settings that include an external integration such as [mail](../mail/README.md). Both open the role-specific pool and run the service until shutdown. The handler checks its grants, registers job kinds, optionally configures `Registry.SetStopBudget` for external calls and returns the result of `jobs.Run`. Return `ErrDrainTimeout` intact so the process exits without closing a pool still in use. [Orders](../../../examples/messaging/orders/internal/expiryworker/command.go) uses the same lifecycle with different permissions and registrations.

`jobs.Main` reads the optional `Telemetry` section. With `jobs.MainWith`, pass a selector for your configuration's telemetry settings or pass `jobs.NoTelemetry` for a configuration without that section. The [local mail worker](../mail/resendworker/worker.go) shows how to select the settings. See [signal collection](../../../docs/decisions/006-observability.md) for export and shutdown behavior.

1. Keep application and worker pools under their own logins. Reserve worker backends for the queue, maintenance, local effects and one River listener outside the pool limit.
2. In the producer's service context create one [enqueue.NewInserter](enqueue/client.go). It has no pool. Use `InsertTx(ctx, tx, args, opts)` on the same pgx transaction as the decision. Set `ScheduledAt` from the saved deadline. Its `traceMetadata` middleware injects `traceparent` and `op_ref` without modifying caller-owned metadata values (`json.RawMessage`), and stays free of `go-zero/core/proc` so one-shot recovery commands can reuse it safely. Roll back every participating write on failure. Reconcile an unknown commit through the original operation identity on the primary.
3. Give each persisted argument shape a stable kind and a compatibility fixture. Use [jobs.Register](client.go) for the kinds this process executes and `jobs.RegisterMaintenance[T]` for retained types on other queues. Registering for maintenance supplies the same River decoder and aliases without enabling another queue. Use the same default retry policy in both roles. Specify one positive concurrency limit per executable queue. Duplicate kinds or conflicting limits are programming errors.
4. Call `jobs.Run(ctx, pool, registry)` with the worker pool and the process lifetime context. The caller owns the pool. Finish registration before starting. `jobs.Run` attaches the single outermost attempt middleware via `boundedWorker.Middleware` (because River v0.51.2 wraps worker middleware outside `Config.Plugins` and built-in `ResumableMiddleware`), so late-admission shutdown checks, `op_ref` restoration, the `river.attempt` child or linked span, attempt metrics, panic recovery, failure sanitization and the single `river attempt` log wrap every worker's own `Middleware(jobRow)` chain as well as River's default plugins and `Work`. Specialized workers (such as a mail delivery worker with its own configuration struct and shutdown budgets) register on the same `Registry` and inherit this attempt boundary automatically. Check state, revision and database time inside the local effect transaction. Use `river.JobCompleteTx[*riverpgxv5.Driver]`, verify the returned state is completed and commit. A stale claim may finish only after proving the obligation has ended or a successor covers it.

An external call may succeed before the worker dies. Reuse the original provider key, confirm its outcome and reconcile uncertainty independently. A completion flag alone cannot establish what happened remotely.

## Leader policy and rollout

Workers can implement `ValidateWorker() error` to check required dependencies. `Run` checks these workers before opening the queue, starting maintenance or claiming jobs. Any failure, a nil worker, a registry with no executable queue, or job arguments implementing `river.JobArgsWithHooks` or `river.JobArgsWithPlugins` (whose `Hooks()`/`Plugins()` callbacks run during client setup and job execution outside the attempt middleware boundary, and whose insert-time or per-job plugin hooks cannot be wrapped by `boundedWorker`) returns `ErrRegistry` for the whole process before accepting work. Registered workers also inherit the client timeout and default fourth-power retry policy (`boundedWorker` overrides both `Timeout` and `NextRetry`). Complete wiring before startup and leave it unchanged while the worker is running.

Custom worker middleware (`Worker.Middleware`) executes in declared order inside the attempt boundary. Call `next` synchronously at most once per layer. Return an error to refuse work before calling `next`. Never retain the callback or invoke it on another goroutine.

* A failure or panic before `next` (including inside `Worker.Middleware` itself, a `nil` middleware element, or a recovered panic during argument decoding inside `next`) is sanitized to a bounded reason (`job_failed`, `job_panic`, a valid `ReasonError`, or safe `river.JobCancel`) with empty stack trace and one `river attempt` record.
* A second call to `next` fails before entering any downstream middleware, even if the first call stopped at a refusal. Skipping `next` while returning `nil` or swallowing an error or panic from the inner chain also fails the attempt.
* When `Work` returns `river.JobCancel`, River receives the cancellation with its sanitized reason even if middleware panics during cleanup. The [queue tests](../../../tests/integration/jobs/middleware_test.go) check the stored result, attempt count and telemetry together.
* If `Work` already returned `nil` and a post-`next` middleware (or River's `ResumableMiddleware`) then errors, panics, or returns `context.Canceled` during shutdown — even if an outer middleware swallows it — the attempt never reports `success` and returns a sanitized `river.JobCancel` so River cancels the job (unless `JobCompleteTx` already committed `completed`) rather than automatically retrying or rewinding an already-committed effect.
* Late claims after process shutdown begins never enter `Worker.Middleware` or `Work`.

Every eligible worker uses schema `app`, a generated River client ID and the following local settings. Size production windows from measured outage, repair and replay requirements.

| Setting | Local behavior |
| --- | --- |
| Attempts | Ten by default including the first claim. River owns the fourth-power retry delay with jitter. Avoid snoozing because it restores attempts. |
| Timeouts | Each registered worker inherits the ten-second client timeout even if its own method would disable it. Rescue starts considering running jobs after one minute. |
| Cleanup | Keep completed jobs for seven days. Cancelled and discarded retention each use the literal duration `-1`. Operators own deliberate disposition and deletion. |
| Indexes | A non-nil empty reindex list leaves maintenance privileges with the database owner. |
| Shutdown | Process cancellation stops fetching. River grants one second to finish before cancelling attempt contexts. The caller waits up to three seconds for actual termination. |

Before entering leader election, `Run` checks every retained kind against registered names and aliases. Caller cancellation or deadline expiry before or during the retained-kind check or River `Start` returns `context.Canceled` or `context.DeadlineExceeded` (`errors.Is`-matchable) rather than collapsing into `job_startup_failed`, while live-context SQL or dependency failures still return `job_startup_failed`. When cancellation or deadline expiry arrives mid-startup after River has opened a listener connection or acquired leadership, `Run` waits up to the drain budget for `client.Stopped()` so River stops partially started services, closes the listener and resigns leadership before returning; `jobs.Main` / `jobs.MainWith` then closes the worker pool, prints `startup_canceled` or `startup_timeout` to stderr and exits 1 without altering retained jobs. On `ErrUnknownKind` (`job_kind_unregistered`), stop the rollout. Inventory **all** states with `SELECT queue, kind, state, count(*) FROM app.river_job GROUP BY queue, kind, state`. Restore a compatible executor for each queue and matching maintenance registrations on every other leader candidate. Keep the local worker independent of broker credentials.

| Retained state | How work can return |
| --- | --- |
| `available` | An executor can claim it. |
| `pending` | A worker login can release it with River retry. |
| `scheduled`, `retryable` | The leader schedules due work. |
| `running` | After a lost claim the leader rescues across queues. An unknown kind can be discarded with attempts left. |
| `cancelled`, `discarded` | The owner can authorize a retry following investigation. A disposition alone leaves the row in place. |
| `completed` | Until cleanup removes the row, the worker login can retry it even after seven days. Completion alone never authorizes a retry. |

River's `JobRetry` and `JobRetryTx` use the same update. They do not consult any running worker's registry. The application login can insert jobs and update `kind` for River's upsert. It cannot change the state of an existing row. The worker login can do so directly through SQL. Restrict its use and keep repairs on the approved path. A maintenance registration supplies a decoder but cannot service a missing queue.

Admission checks names once. Verify the argument format with each supported reader before registering an alias. Stop or upgrade incompatible replicas before introducing a new writer, retrying old work or reconnecting a restored database. A restore can bring back any state. Retire a decoder only after writers have stopped emitting that format, no such rows remain and all supported restore and retry windows have closed. Roll back only to a binary able to read everything still recoverable.

On shutdown, a claim that reaches admission after process cancellation skips the worker and waits up to two seconds for River to cancel its attempt context. If cancellation never arrives, the claim fails normally. Workers interrupted by shutdown should return `ctx.Err()` or `context.Cause(ctx)`. River then makes the job available again without spending an attempt or recording a failure, even on the last claim.

River tracks each admitted execution and joins it before closing `Stopped()`. Release dependencies after a normal return. On `ErrDrainTimeout` terminate the process immediately without running dependency cleanup. An executor may still be using those resources. Allow enough supervisor grace for shutdown and any additional connection drain.

## Detect and repair stalled work

The worker logs queue, kind, attempt, duration, overdue milliseconds, outcome and reason in one `river attempt` entry. A successful attempt leaves the reason empty. For a cancellation the log and span carry a bounded reason such as `mail_conflict`. The job still returns `river.JobCancel` so River records the cancellation. Check startup diagnostics on stderr first. `job_registry_invalid` means the worker wiring is incomplete or invalid. `job_kind_unregistered` requires compatible decoders. `job_access_check_failed` means the service could not verify its data access. `startup_canceled` and `startup_timeout` report caller cancellation or deadline expiry during startup after cleanup; `job_startup_failed` reports a database or River startup failure while the caller context remained live. Check connectivity, schema and grants before restarting.

| Jobs technical reason | What the attempt boundary established |
| --- | --- |
| `job_commit_unknown` | A local PostgreSQL commit returned `postgres.ErrCommitUnknown`. Reconcile from durable state before repeating side effects. |
| `job_target_rejected` | Database target or privilege validation failed (`postgres.ErrTarget`). |
| `job_db_unavailable` | PostgreSQL closed or rejected the connection, reported a retryable lock or serialization conflict, or failed schema/access checks. |
| `job_db_timeout` | A database query or attempt deadline expired (`context.DeadlineExceeded` or PostgreSQL query cancellation). |
| `job_failed` | Any unclassified worker error, joined error, invalid `ReasonError` token, or typed-nil error consumed an attempt. |
| `job_panic` | A recovered panic in middleware, argument decoding or `Work` consumed an attempt (or cancelled the job when it occurred after `Work` returned `nil`). |

River stores the sanitized failure in `errors` and each domain component owns the semantics and codes of its own attempt reasons. To surface a safe reason without editing `internal/platform/jobs` or maintaining a central registry, define immutable sentinel values that satisfy `jobs.ReasonError` (`Error() string` and `JobReason() string`) structurally in the owning package — see [Mail delivery](../mail/README.md#failure-classification-and-operator-inspection) ([`mailworker`](../mail/worker/errors.go)), [Outbox relay](../outbox/README.md#enqueue-and-deliver) ([`relay`](../outbox/relay/errors.go)) and [Payments](../../../examples/payments/enqueue/enqueue.go). Structural satisfaction keeps producers, provider adapters and one-shot recovery commands free of `internal/platform/jobs` and `go-zero/core/proc`.

The attempt boundary accepts a `ReasonError` only when it is a non-nil leaf error (implementing neither `Unwrap() error` nor `Unwrap() []error`), `JobReason()` matches `^[a-z0-9][a-z0-9_-]{0,63}$`, and `Error() == JobReason()`. Accepted reasons are replaced with a plain token error before returning to River or recording telemetry so struct fields, provider bodies, raw error text and custom `Is`/`As` hooks cannot leak or smuggle River directives such as snoozing.

An explicit `river.JobCancel(err)` permanently cancels the job while preserving any valid inner `ReasonError` (`JobCancelError: <reason>`) or collapsing unknown errors to `JobCancelError: job_failed`. Single-chain error wrapping (`fmt.Errorf("...: %w", err)` or a single-error wrapper type) preserves an inner `ReasonError`, cancellation and shutdown interruption while stripping outer private text. Joined errors (`errors.Join` or `Unwrap() []error`) refuse `ReasonError`, `river.JobCancel` and shutdown `context.Canceled`, falling through to `postgres.ErrCommitUnknown` and `postgres.Classify` (`job_commit_unknown`, `job_target_rejected`, `job_db_unavailable`, `job_db_timeout`) before collapsing to `job_failed` (or `JobCancelError: job_failed` inside `river.JobCancel`). A shutdown interruption before an external call leaves no failure entry and restores the attempt; once a publisher or mail transport is called, cancellation without a confirmed result consumes an attempt and a later retry can still be a duplicate.

Inspect the owner database independently because a crash may suppress a final log. This query shows the local backlog without exporting job arguments or identifiers.

```sql
SELECT EXISTS (SELECT FROM app.river_leader WHERE expires_at > now()) AS leader_present;

SELECT queue, kind, state, count(*) AS jobs,
       max(now() - scheduled_at) FILTER (WHERE scheduled_at <= now()) AS oldest_due,
       max(now() - attempted_at) FILTER (WHERE state = 'running') AS longest_running
FROM app.river_job
WHERE state <> 'completed'
GROUP BY queue, kind, state;
```

Check leader presence, compatible registrations, queue capacity, role grants and database health when overdue age grows. A last claim can exhaust attempts before execution. Inspect the original business decision and any external evidence first. For authorized retries, save the repair decision and retry the job on the same `pgx.Tx` using [repair.RetryTx](repair/retry.go).

`repair.RetryTx` stays free of `go-zero/core/proc` so one-shot recovery commands can reuse it without loading worker or server lifecycles, and serving commands are barred from linking it. Callers keep authorization, proof of safe retry, sibling-job checks, audit writes, transaction ownership and any caller-specific attempt caps (such as Payments' single-inquiry `max_attempts = attempt + 1` cap). `repair.RetryTx` runs `JobRetryTx` inside a PostgreSQL savepoint on the caller's transaction, verifies the returned row's ID, kind, queue, `available` state, expected attempt, `NULL` finalization and `max_attempts > attempt`, and rolls back the savepoint on any violation (or aborts the outer transaction if savepoint cleanup or release fails) so an invalid mutation cannot commit. It separates `ErrInvalid`, `ErrNotFound`, `ErrRunning` (when River leaves a running job untouched) and `ErrMismatch` from PostgreSQL and context errors, verified in [river_repair_test.go](../../../tests/messaging/database/river_repair_test.go). Retain unresolved history and close admission before exhausting storage. Never infer a successful effect from an empty queue.
