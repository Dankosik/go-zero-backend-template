# Durable local jobs

Use a periodic loop for harmless reads where missing a tick is acceptable (wait after each call). For required actions, persist operation identity, expected state, and deadline in the owner's database. Each durable worker replica can run River maintenance.

## Enqueue and execute

Follow [Extend and Schedule](../../../examples/messaging/orders/internal/expiry/schedule.go) (conditional update → `InsertTx`) and [draft expiry](../../../examples/messaging/orders/README.md#draft-expiry) (rollback, restart, cancellation on PostgreSQL alone). Supply effect, arguments, and obsolescence rule; local jobs need no broker, Outbox, or Inbox.

* **Database setup:** Declare owner, roles, and [jobsmigrate.River{}](migrate/river.go) in the migration command ([orders/cmd/migrate](../../../examples/messaging/orders/cmd/migrate/main.go)); copy [app+worker](../../../examples/messaging/orders/migrations/00002_river.sql) or [worker-only](../../../examples/messaging/projection/migrations/00002_river.sql) grants as `NNNNN_river.sql` ([River migrations](migrate/README.md), [PostgreSQL migrator](../postgres/migrate/README.md), [DB tests](../../../tests/messaging/database/database_test.go), [how to run](../../../tests/messaging.md)). Preserve earlier migrations, run native River before dependent Goose SQL under the migration login, and verify grants pre-start; serving processes never migrate.
* **Entrypoints:** Standalone local Resend mail copies [Invitations worker](../../../examples/invitations/jobs/cmd/worker/) wired to [resendworker.Local](../mail/resendworker/worker.go) (access check + `PrepareTx`). Custom/multi-queue workers use [jobs.Main](command.go) (PG-only, optional `Telemetry`) or [jobs.MainWith](command.go) (typed config with external deps like [mail](../mail/README.md); telemetry selector or `jobs.NoTelemetry` — see [resendworker](../mail/resendworker/worker.go), [observability](../../../docs/decisions/006-observability.md), [Orders](../../../examples/messaging/orders/internal/expiryworker/command.go)). Both open the role pool until shutdown; handler checks grants, registers kinds, optionally sets `Registry.SetStopBudget`, and returns `jobs.Run` intact (`ErrDrainTimeout` exits without closing an in-use pool).

**Producer and worker steps:**

1. Isolate app and worker logins/pools; reserve worker backends for queue, maintenance, local effects, plus 1 River listener outside pool limit.
2. Create one pool-less [enqueue.NewInserter](enqueue/client.go) in producer context; call `InsertTx(ctx, tx, args, opts)` on the winning `pgx.Tx` with `ScheduledAt` from the saved deadline. Its `river.JobInsertMiddlewareFunc` injects `traceparent`/`op_ref` without mutating caller `jsontext.Value` metadata and omits `go-zero/core/proc` (safe for one-shot recovery). Roll back on error; reconcile unknown commits via operation identity on primary.
3. Give each persisted arg shape a stable kind + compatibility fixture. Register executed kinds via [jobs.Register](client.go) (one positive limit per executable queue) and retained kinds on other queues via `jobs.RegisterMaintenance[T]` (decoder, aliases, default retry without enabling the queue). Duplicate kinds or conflicting limits fail wiring.
4. Call `jobs.Run(ctx, pool, registry)` after registration (caller owns pool). In the local effect tx, verify state, revision, DB time; call `river.JobCompleteTx[*riverpgxv5.Driver]`, confirm completed, and commit. Stale claims finish only after proving obligation ended or a successor covers it. For external calls, reuse original provider key, confirm outcome, and reconcile uncertainty independently (completion flags alone prove nothing remotely).

## Leader policy and rollout

### Wiring and attempt middleware

Optional `ValidateWorker() error` runs before opening queues, maintenance, or claims. `Run` fails process-wide with `ErrRegistry` on `ValidateWorker` error, nil worker, no executable queue, or args implementing `river.JobArgsWithHooks`/`river.JobArgsWithPlugins` (`Hooks()`/`Plugins()` run outside `boundedWorker` and cannot be wrapped). Finish wiring pre-start; never mutate while running.

`jobs.Run` wraps every worker on `Registry` in `boundedWorker` (overriding `Timeout` and `NextRetry` for the 10s timeout + `n^4` retry). Because River v0.51.2 runs worker middleware outside `Config.Plugins` and `ResumableMiddleware`, `boundedWorker.Middleware` is the outermost attempt boundary: late-admission shutdown check, `op_ref` restore, `river.attempt` child/linked span, metrics, panic recovery, sanitization, and one `river attempt` log wrap `Worker.Middleware(jobRow)`, River default plugins, and `Work`.

Custom `Worker.Middleware` runs in declared order inside that boundary:

* Call `next` synchronously ≤1 time; return error pre-`next` to refuse; never retain/spawn `next`.
* Pre-`next` failure/panic (in `Worker.Middleware`, nil element, or arg-decode panic inside `next`) sanitizes to bounded reason (`job_failed`, `job_panic`, valid `ReasonError`, or safe `river.JobCancel`), empty stack trace, one `river attempt` log.
* Second `next` call fails before downstream middleware (even after refusal); skipping `next` with `nil` or swallowing inner error/panic fails the attempt.
* If `Work` returns `river.JobCancel`, River gets sanitized cancel even if cleanup middleware panics ([middleware_test.go](../../../tests/integration/jobs/middleware_test.go)).
* If `Work` returns `nil` and post-`next` middleware or `ResumableMiddleware` then errors, panics, or returns `context.Canceled` on shutdown (even if swallowed outer), attempt never reports `success` and returns sanitized `river.JobCancel` (unless `JobCompleteTx` committed `completed`) to prevent auto-retry of a committed effect.
* Late claims post-shutdown never enter `Worker.Middleware` or `Work`.

### Local River v0.51.2 settings

Schema `app`, generated River client ID; size production windows from measured outage/repair/replay needs:

| Setting | Local behavior |
| --- | --- |
| Attempts | 10 default (incl. first claim); `n^4` retry + jitter. Avoid snoozing (restores attempts). |
| Timeouts | 10s client timeout inherited by all workers (overrides disable); rescue at 1m. |
| Cleanup | Completed 7d; cancelled/discarded literal `-1` (operator-owned disposition/deletion). |
| Indexes | Non-nil empty reindex slice leaves maintenance with DB owner. |
| Shutdown | Cancel stops fetch; 1s River grace pre-attempt-cancel; 3s caller wait; late post-cancel claims skip worker and wait ≤2s for attempt cancel (else fail normally). |

### Startup, shutdown, and kind retirement

* **Startup admission:** Validates all retained kinds against registered names/aliases pre-election. Caller cancel/deadline pre- or mid-check/River `Start` returns `context.Canceled`/`context.DeadlineExceeded` (`errors.Is`-matchable); mid-startup after listener/leadership starts, `Run` waits up to drain budget for `client.Stopped()` to close listener and resign leadership (`jobs.Main`/`MainWith` closes pool, prints `startup_canceled`/`startup_timeout`, exits `1` without touching retained jobs). Live-context DB/River failures return `job_startup_failed`.
* **Unknown kind (`ErrUnknownKind`):** Stop rollout; inventory via `SELECT queue, kind, state, count(*) FROM app.river_job GROUP BY queue, kind, state`; restore compatible executor per queue + maintenance registrations on every leader candidate; keep worker free of broker credentials.
* **Shutdown:** Interrupted workers return `ctx.Err()`/`context.Cause(ctx)` so River returns job to `available` without spending an attempt or recording failure (even on last claim). River joins admitted runs before `Stopped()`; release deps after normal return. On `ErrDrainTimeout`, exit immediately without cleanup (executor may use resources); size supervisor grace for shutdown + drain.
* **Evolution & roles:** Admission checks names once. Verify format across readers pre-alias; stop/upgrade incompatible replicas before new writers, retries, or DB restores (restores bring back any state). Retire decoders only after writers stop, zero rows remain, and restore/retry windows close; roll back only to binaries reading all recoverable kinds. `JobRetry`/`JobRetryTx` ignore running registries; app login inserts/updates `kind` (upsert) without altering state, while worker login can via SQL (keep repairs on approved path); maintenance registrations decode only and cannot service missing queues.

| Retained state | How work can return |
| --- | --- |
| `available` | Executor can claim. |
| `pending` | Worker login releases via River retry. |
| `scheduled`, `retryable` | Leader schedules due work. |
| `running` | Leader rescues lost claim across queues; unknown kind can discard with attempts left. |
| `cancelled`, `discarded` | Owner authorizes retry post-investigation; disposition alone keeps row. |
| `completed` | Worker login can retry until cleanup (even past 7d); completion alone never authorizes retry. |

## Detect and repair stalled work

One `river attempt` log per run (`queue`, `kind`, `attempt`, `duration`, overdue ms, `outcome`, `reason` — empty on success; bounded token e.g. `mail_conflict` on `river.JobCancel`).

| Stderr startup code | Meaning |
| --- | --- |
| `job_registry_invalid` | Invalid wiring (`ErrRegistry`). |
| `job_kind_unregistered` | Unregistered retained kind (`ErrUnknownKind`). |
| `job_access_check_failed` | Access/grant check failed. |
| `startup_canceled`, `startup_timeout` | Startup cancel/deadline (post-cleanup). |
| `job_startup_failed` | Live-context DB/River startup failure; check connectivity, schema, grants. |

| Jobs technical reason | Established boundary |
| --- | --- |
| `job_commit_unknown` | Local commit returned `postgres.ErrCommitUnknown`; reconcile durable state first. |
| `job_target_rejected` | Target/privilege check failed (`postgres.ErrTarget`). |
| `job_db_unavailable` | Closed/rejected conn, retryable lock/serialization conflict, or schema/access error. |
| `job_db_timeout` | Query/attempt deadline (`context.DeadlineExceeded` or PG query cancel). |
| `job_failed` | Unclassified, joined, invalid `ReasonError`, or typed-nil error spent an attempt. |
| `job_panic` | Recovered panic in middleware, arg decode, or `Work` (cancelled if post-`Work`). |

### ReasonError and sanitization

Domain packages own reasons via immutable sentinels structurally satisfying `jobs.ReasonError` (`Error() string`, `JobReason() string`) — no `internal/platform/jobs` or `go-zero/core/proc` import ([Mail](../mail/README.md#failure-classification-and-operator-inspection) [`mailworker`](../mail/worker/errors.go), [Outbox](../outbox/README.md#enqueue-and-deliver) [`relay`](../outbox/relay/errors.go), [Payments](../../../examples/payments/enqueue/enqueue.go)).

* **Contract:** Non-nil leaf (no `Unwrap() error`/`Unwrap() []error`), `JobReason()` matches `^[a-z0-9][a-z0-9_-]{0,63}$`, `Error() == JobReason()`. Replaced with plain token error before River/telemetry so fields, bodies, raw text, and custom `Is`/`As` cannot leak or smuggle directives (snooze).
* **Wrapping & joins:** `river.JobCancel(err)` permanently cancels as `JobCancelError: <reason>` or `JobCancelError: job_failed`. Single-chain `%w` preserves inner `ReasonError`, cancel, and shutdown interruption while stripping outer text. Joined errors (`errors.Join`/`Unwrap() []error`) reject `ReasonError`, `JobCancel`, and shutdown `context.Canceled`, falling through to `postgres.ErrCommitUnknown` and `postgres.Classify` (`job_commit_unknown`, `job_target_rejected`, `job_db_unavailable`, `job_db_timeout`) then `job_failed` (or `JobCancelError: job_failed`). Pre-external-call shutdown restores attempt without failure; post-call unconfirmed cancel spends an attempt and may duplicate.

### Backlog inspection and repair

Inspect PostgreSQL directly (crashes suppress logs) via [river_backlog.sql](../../../docs/operations/sql/river_backlog.sql) (leader presence and non-completed backlog without args/IDs). On growing overdue age, check leader, registrations, capacity, grants, and DB health; final claims can exhaust pre-execution. Inspect business decisions/external evidence first, retain unresolved history, close admission before storage exhaustion, never infer success from an empty queue.

Persist authorized repairs and retry on the same `pgx.Tx` with [repair.RetryTx](repair/retry.go):

* Omits `go-zero/core/proc` (one-shot recovery only; serving binaries barred from linking).
* Callers own authorization, safe-retry proof, sibling checks, audit writes, tx ownership, and attempt caps (e.g. Payments `max_attempts = attempt + 1`).
* Runs `JobRetryTx` in a savepoint on caller's `pgx.Tx`; verifies ID, kind, queue, `available`, expected attempt, `NULL` finalization, `max_attempts > attempt`; rolls back savepoint on violation (aborts outer tx if savepoint cleanup/release fails).
* Separates `ErrInvalid`, `ErrNotFound`, `ErrRunning` (running job untouched), `ErrMismatch` from DB/context errors ([river_repair_test.go](../../../tests/messaging/database/river_repair_test.go)).
