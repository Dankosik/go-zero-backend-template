# River jobs, delayed work and PostgreSQL release

[Messaging guide](README.md) · [Recovery](recovery.md) · [Operations](operations.md) · [ADR 011](../../decisions/011-postgres.md)

Standalone guide for brokerless PostgreSQL + River adopters. APIs, worker setup, and release checklists live in [jobs](../../../internal/platform/jobs/README.md), [postgres](../../../internal/platform/postgres/README.md), and [backend handoff](../../operations/release.md).

## Local work with a deadline

Use a post-completion timer loop when missed ticks are harmless. For required delayed work, persist operation ID, entity ID, expected revision, due time, and state, calling `InsertTx` with `ScheduledAt` in the same `pgx.Tx`.

```mermaid
sequenceDiagram
    participant A as API
    participant P as Service PostgreSQL
    participant W as River worker
    participant L as Maintenance leader
    A->>P: BEGIN
    A->>P: Save request and due time
    A->>P: InsertTx with ScheduledAt
    A->>P: COMMIT
    P-->>A: Success
    Note over A,W: Stop every process
    Note over P: Durable request and job remain
    Note over W,L: Restart after due time
    L->>P: Schedule eligible work
    W->>P: Claim job
    W->>P: BEGIN
    W->>P: Check business state, revision and deadline
    W->>P: Apply local effect
    W->>P: JobCompleteTx
    W->>P: COMMIT
    Note over P: Effect and completion saved
```

For local-only effects, call [`JobCompleteTx`](https://github.com/riverqueue/river/blob/v0.51.2/job_complete_tx.go) inside the business tx, checking returned state/errors while keeping conditional updates and stable operation IDs (job completion cannot prove an external call). Due time defines eligibility only (DB outage, leader turnover, scheduler lag, busy workers, network, clock skew delay execution); enforce early-execution bounds against the DB clock at mutation time and measure overdue age.

```mermaid
stateDiagram-v2
    [*] --> Uncommitted: InsertTx
    Uncommitted --> Absent: Rollback
    Uncommitted --> Available: COMMIT
    Uncommitted --> Scheduled: COMMIT with due time
    Scheduled --> Available: Due
    Available --> Running: Claim
    Running --> Completed: Local commit or confirmed PubAck
    Running --> Retryable: Transient or uncertain failure
    Retryable --> Available: Next attempt
    Running --> Running: Worker dies
    Running --> Retryable: Rescue with attempts left
    Running --> Discarded: Attempts exhausted
    Running --> Cancelled: Cancellation recorded
    Discarded --> Review: Owner investigates
    Cancelled --> Review: Check obligation
    Review --> Available: Authorized retry
    Review --> Disposed: Recorded decision
```

`Uncommitted`, `Absent`, `Review`, and `Disposed` are protocol/operator states around the native [River v0.51.2 state machine](https://github.com/riverqueue/river/blob/v0.51.2/docs/state_machine.md).

## Draft expiry

[Orders expiry worker](../../../examples/messaging/orders/internal/expiryworker/) runs `DraftExpiryCheck` with zero NATS processes, config, or creds. Count expiry and publication kinds separately (1 publication per accepted fact). Inside `JobCompleteTx`:

```sql
UPDATE app.order_draft
SET status = 'expired', revision = revision + 1
WHERE tenant_id = $1 AND draft_id = $2
  AND revision = $3 AND status = 'draft'
  AND expires_at <= now()
RETURNING revision;
```

* **Zero-row reconciliation:** Returning a row proves transition. On zero rows, inspect authoritative state before completing: terminal or superseded with successor scheduled → obsolete no-op; early claim → preserve durable wake-up for real deadline; missing row or unexplained missing successor → reconcile. Every revision-advancing edit while expiry applies must preserve wake-up coverage atomically.
* **Extension, cancellation, placement:** Pause rev-4 claimant, extend deadline + schedule rev 5 atomically, resume rev 4 → rev 4 makes no transition, rev 5 expires once (repeat with cancellation & lost completion reply). Placement checks authoritative deadline at its decision boundary (agreed clock; expiry tx uses tx time). Cancel by persisting decision first + `JobCancelTx` in same tx; cancellation cannot recall delivered work (compensate instead), forbid routine cancellation of required publications, retain cancelled rows until disposition.
* **Recurring business-day / DST:** Key periods explicitly—e.g. `(daily_report, business_date, tenant)`—comparing completed vs due periods post-downtime (latest-success timestamps hide holes). Fix TZ, skipped/repeated DST hours, combinability, predecessor dependencies; trigger via periodic River job and replay gaps within spare capacity.

## Pinned River v0.51.2 invariants

| Behavior | Upstream proof (`river v0.51.2`) | Guard |
| --- | --- | --- |
| Zero retention silently deletes | [`client.go#L115-L137`](https://github.com/riverqueue/river/blob/v0.51.2/client.go#L115-L137) defaults 1d completed/cancelled, 7d discarded; [`job_cleaner.go#L210-L233`](https://github.com/riverqueue/river/blob/v0.51.2/internal/maintenance/job_cleaner.go#L210-L233) checks each independently | Set `CancelledJobRetentionPeriod` and `DiscardedJobRetentionPeriod` to literal `-1` on every eligible leader; size `CompletedJobRetentionPeriod` for broker repair; separate `publish`/`default` queues with bounded `MaxWorkers` & finite `MaxAttempts` |
| `JobSnooze` outlives `MaxAttempts` | [`job_executor.go#L425-L456`](https://github.com/riverqueue/river/blob/v0.51.2/internal/jobexecutor/job_executor.go#L425-L456) increments metadata & decrements attempt | Use retries for publish, `ScheduledAt` for initial delay; snoozing kinds must bound count + elapsed age from original obligation across restarts (no generic wrapper pre-caller) |
| Claim precedes `Work` | [`river_job.sql#L203-L241`](https://github.com/riverqueue/river/blob/v0.51.2/riverdriver/riverpgxv5/internal/dbsqlc/river_job.sql#L203-L241) increments attempts at claim | With `MaxAttempts=1`, death before `Work` discards identically to post-external-success death—reconcile by stable op ID before manual retry |
| Negative timeout strands; partial leader discards unknown kind | [`job_rescuer.go#L338-L376`](https://github.com/riverqueue/river/blob/v0.51.2/internal/maintenance/job_rescuer.go#L338-L376) ignores negative-timeout known jobs & discards unknown kinds even with attempts left; [`FetchOnlyKnownKinds` (`client.go#L156-L167`)](https://github.com/riverqueue/river/blob/v0.51.2/client.go#L156-L167) filters fetch only | Finite `JobTimeout`, `RescueStuckJobsAfter` > max legitimate execution + margin; split long work into restartable steps; register every retained kind on every leader |

## Add a job kind

[Orders commands](../../../examples/messaging/orders/cmd/) share a DB, can both lead maintenance, and each fetch one queue:

| Command | Executes (`jobs.Register`) | Maintenance-only (`jobs.RegisterMaintenance`) |
| --- | --- | --- |
| `orders-jobs` | Draft expiry on `default` | Publication arguments |
| `orders-worker` | Publication on `publish` | Expiry arguments |

Keep decoders for all retained versions/aliases. Register real handlers where fetched and maintenance-only arg types (no executor, no broker access) on other leaders with identical [retention/rescue/retry policy](../../../internal/platform/jobs/client.go). Replace incompatible leaders before enabling writers (startup rejects unknown kinds already in PG, not future inserts while an old leader runs). Test with [TestWorkerRecovery](../../../examples/messaging/integration/worker_recovery_test.go) & [expiry recovery](../../../examples/messaging/orders/integration/expiryworker/recovery_test.go) (artificial aging tests rescue logic only; measure real latency separately). Roll back only while prior binaries know all outstanding kinds, else fence writers.

## PostgreSQL ownership and River schema release

One DB per service (`app`, `migrations` schemas), direct logins, verified targets, restricted `search_path`, revoked `PUBLIC` routine defaults, distinct app/worker/migrator creds ([deploy/postgres.sql](../../../deploy/postgres.sql), [postgres README](../../../internal/platform/postgres/README.md), [ADR 011](../../decisions/011-postgres.md)). Never copy app creds to workers or auto-run `Down`; repair forward.

* **Empty-DB bootstrap conflict proof:** Running `rivermigrate` pre-Goose on an empty DB fails: (1) provision empty DB → (2) apply River into `app` → (3) start Goose with neither `migrations.goose_db_version` nor `migrations.release_file` while `app` is populated → (4) [history guard](../../../internal/platform/postgres/migrate/history.go) returns `migration_history` (new schema with `CREATE` also fails [target check](../../../internal/platform/postgres/pool.go)). **Fix:** Commit initial Goose journal + admitted ordered file list atomically first (prefix guard rejects empty ledger), verify prior ledger/collisions on populated DBs, run pinned River versions pre-dependent Goose SQL; on interruption verify prefix & resume missing steps only.
* **Single-session lock & Goose 3.30.2 guard:** [NewMigrationPool](../../../internal/platform/postgres/pool.go) pins one verified session without replacement (pool max=1 alone allows physical replacement; separate lock conn can drop mid-DDL). [`pgx v5.13.0` `stdlib.OpenDBFromPool`](https://github.com/jackc/pgx/blob/v5.13.0/stdlib/sql.go#L246-L255) shares that session sequentially between Goose and `riverpgxv5` (reentrant [PG session locks](https://www.postgresql.org/docs/18/explicit-locking.html#ADVISORY-LOCKS) need matching unlocks; close `*sql.DB` before pool). Keep [`GetDBVersion`](../../../internal/platform/postgres/migrate/) pre-`UpByOne`: **Goose 3.30.2** otherwise silently recreates a missing journal and runs all migrations (proved by renaming journal during River setup → `migration_history`). Verified in [migration_test.go](../../../tests/messaging/database/migration_test.go) across PID/lock, bootstrap/004–006/pre-Goose kills, and populated upgrades.
* **Per-version commits & SQL export:** Never use deprecated [`MigrateTx` (`river_migrate.go#L326-L358`)](https://github.com/riverqueue/river/blob/v0.51.2/rivermigrate/river_migrate.go#L326-L358): [004](https://github.com/riverqueue/river/blob/v0.51.2/riverdriver/riverpgxv5/migration/main/004_pending_and_more.up.sql) adds enum `pending` and [006](https://github.com/riverqueue/river/blob/v0.51.2/riverdriver/riverpgxv5/migration/main/006_bulk_unique.up.sql) uses it, requiring a commit under [PG `ALTER TYPE`](https://www.postgresql.org/docs/18/sql-altertype.html). Use [native `Migrate` (`river_migrate.go#L613-L639`)](https://github.com/riverqueue/river/blob/v0.51.2/rivermigrate/river_migrate.go#L613-L639). Escape hatch: [River SQL export](https://riverqueue.com/docs/migrations#exporting-sql-for-use-in-other-frameworks) (omit tracking version, pin/diff SQL, let Goose own history; never mix with `rivermigrate`).
* **Enqueue & worker grant proofs:** [`riverpgxv5` insert SQL (`river_job.sql#L278-L337`)](https://github.com/riverqueue/river/blob/v0.51.2/riverdriver/riverpgxv5/internal/dbsqlc/river_job.sql#L278-L337) runs `nextval` + `ON CONFLICT DO UPDATE SET kind = river_job.kind` even without uniqueness ([PG `INSERT`](https://www.postgresql.org/docs/18/sql-insert.html)). [00002_river.sql](../../../examples/messaging/orders/migrations/00002_river.sql) grants `river_job_id_seq` `USAGE`, column `INSERT`, `SELECT`, `UPDATE(kind)`, and `EXECUTE` on `river_job_state_in_bitmask` (revoking breaks conflict index inference on **PostgreSQL 18.7**, proved in [database_test.go](../../../tests/messaging/database/database_test.go); evaluate `UPDATE(kind)` trust). [004 (`#L23-L24`)](https://github.com/riverqueue/river/blob/v0.51.2/riverdriver/riverpgxv5/migration/main/004_pending_and_more.up.sql#L23-L24) drops `river_job_notify()`—never grant it. Set non-nil `ReindexerIndexNames: []string{}` ([`client.go#L367-L370`](https://github.com/riverqueue/river/blob/v0.51.2/client.go#L367-L370), [Reindexer](https://github.com/riverqueue/river/blob/v0.51.2/internal/maintenance/reindexer.go), [PG `REINDEX`](https://www.postgresql.org/docs/18/sql-reindex.html)) so workers need no `REINDEX` rights (nil enables defaults; DB owner reindexes).

[`privateHistory`](../../../internal/platform/postgres/migrate/history.go) verifies declared roles (allowing worker-only `audit_worker`), missing logins, isolation, ownership, memberships, and `PUBLIC` defaults:

| Identity | Positive | Negative |
| --- | --- | --- |
| Operator | Provision roles, DB, schemas, `CONNECT`, rotation | No runtime admin login |
| `orders_migrator` | DDL, ledger, River/Goose upgrades, grants | Never serve buyer traffic |
| `orders_app` | Drafts, receipts, real `InsertTx` | No DDL, `DELETE`, payload/state edits, queue maintenance, journal |
| `orders_worker` | DML on `river_job`, `river_queue`, `river_leader` (claim, finish, retry, schedule, rescue, leader, retention) + required projections | No DDL, ownership, unrelated tables, other DBs |
| `audit_worker` | Inbox, audit, gaps, quarantine, optional follow-up | No Orders access |
| Recovery operator | Scoped inspection/repair with audit trail | No unrestricted buyer-API recovery endpoint |
