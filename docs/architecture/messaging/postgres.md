# PostgreSQL ownership and River schema release

[Stage 4 guide](README.md) · [ADR 011](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/decisions/011-postgres.md) · [PostgreSQL procedure](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/internal/platform/postgres/README.md) · [Release gates](verification.md)

Keep a database per service. The operator owns the database and schemas `app` and `migrations`. A stable migration login owns created objects. Only the approved release executable applies DDL. Keep direct logins, verified targets, a restricted search path and least privilege on new objects. Do not copy application credentials into workers.

## Resolve the bootstrap conflict

The [technology register](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/docs/technology.md#postgresql-profile) puts matching rivermigrate before application SQL that references River. Running it before Stage 3 history initialization on an empty product is unsafe.

1. Provision an empty owner database.
2. Run River migrations in `app`.
3. Start the existing Goose executable. Neither `migrations.goose_db_version` nor `migrations.release_file` exists, yet `app` is populated.
4. [The history guard](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/dev/migrate/history.go#L81-L101) returns `migration_history`. A new schema with CREATE rights would also conflict with [the target check](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/internal/platform/postgres/pool.go).

Preserve the empty-database guard. Admit the immutable release and initialize the source ledger and initial Goose journal row first. River still precedes every dependent application migration.

```mermaid
flowchart TD
    M[Approved release manifest] --> V[Verify owner, executable and SQL]
    V --> L[Acquire session advisory lock]
    L --> B[Check or initialize Stage 3 history]
    B --> R[Apply pinned River versions]
    R --> G[Apply dependent Goose migrations]
    G --> P[Verify histories, objects, grants and verify.sql]
    P --> E[Record result and release lock]
    E --> A[Admit compatible processes]
    R -->|Failure| F[Stop rollout and retain history]
    G -->|Failure| F
    P -->|Failure| F
```

Serialize releases per database outside the SQL lock as well. Bind the admitted source, ordered application SQL, hashes, expected River line and versions, upstream migration content, executable, application digest and postconditions. Verify the actual history prefix before continuing a partial run. Keep append-only Goose files, source admission, session checks, concurrent-index checks, SQL lint and owner verification. Check grants after every update and both generations of every writer before admitting changes.

### Admit and resume one release

* **Fresh database.** Commit initial history and the admitted ordered file list together. [The existing prefix check](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/dev/migrate/history.go#L157-L179) rejects a previously initialized ledger with zero admitted files. A crash between separate commits would strand bootstrap. Keep that protection.
* **Populated Stage 3 database.** Verify its prior ledger and objects first. Check for collisions with River object names, preserve all file hashes and rows, and admit only the additive extension.
* **Every run.** Declare the enabled River integration, migration line, pinned module version, ordered migration hashes, target and role set in the reviewed release package. Refuse an unavailable required migrator, unsupported line, downgrade, unapproved content or a non-contiguous history before running dependent SQL. A maximum version alone cannot prove the prefix.
* **Interrupted release.** After a River version commits but before final verification, reopen under the same approved manifest. Match native history and actual objects to the approved prefix and resume missing versions only. Stop for owner reconciliation on drift. Recheck grants and verify.sql before enabling runtime logins. Use native River history and the existing external approval first. Add another registry only if it would establish a missing fact.

## First integration experiment

**Proposed, unverified.** [The current runner](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/dev/migrate/main.go#L77-L145) uses a single-connection `database/sql` pool, a session locker, sequential UpByOne and a final verification. A separate lock connection can disappear while DDL continues. A nested checkout can deadlock on a pool of one. A maximum of one connection also allows replacement of that physical session after failure.

Qualify a migration-only pgxpool with one physical session. Perform the existing migrator identity and target checks before use. Acquire the same advisory lock on the executing session and fail this attempt on loss of that session. Use [stdlib.OpenDBFromPool](https://github.com/jackc/pgx/blob/v5.13.0/stdlib/sql.go#L246-L255) for Goose and the same underlying pool for riverpgxv5. Invoke the phases sequentially, releasing every borrower before its successor. Preserve Goose's inner guard. Reentrant [PostgreSQL session locks](https://www.postgresql.org/docs/18/explicit-locking.html#ADVISORY-LOCKS) require matching unlocks. Close both handles in ownership order.

Prove the backend PID, lock ownership throughout DDL, mutual exclusion against another runner, no hang at pool size one and refusal to continue on a replacement connection. Kill the executing session and restart under the same approved manifest. Repeat on a populated Stage 3 database, on a fresh database and after each partially successful phase. Only implementation evidence can settle whether to keep this integration.

### Preserve per-version commits

Do not wrap the entire River history in one `MigrateTx`. [That method is deprecated](https://github.com/riverqueue/river/blob/v0.51.2/rivermigrate/river_migrate.go#L326-L358). Version [004](https://github.com/riverqueue/river/blob/v0.51.2/riverdriver/riverpgxv5/migration/main/004_pending_and_more.up.sql) adds the `pending` enum value and [006](https://github.com/riverqueue/river/blob/v0.51.2/riverdriver/riverpgxv5/migration/main/006_bulk_unique.up.sql) uses it. [PostgreSQL ALTER TYPE](https://www.postgresql.org/docs/18/sql-altertype.html) requires a commit before use. [Native Migrate](https://github.com/riverqueue/river/blob/v0.51.2/rivermigrate/river_migrate.go#L613-L639) handles separate version transactions. Exercise failure between these versions and rerun.

If the shared-session mechanism is too complex or fails the experiment, review [River's supported SQL export](https://riverqueue.com/docs/migrations#exporting-sql-for-use-in-other-frameworks). With external history only, omit River's tracking version as documented, preserve version boundaries and statement blocks, pin and compare SQL against the selected upstream version, and let Goose own the history. Record this change to the migration profile explicitly. Never run exported SQL and rivermigrate against the same objects.

## Logins and grants

[Provisioning](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/deploy/postgres.sql) currently defines `<owner>_app` and `<owner>_migrator`. [NewPool](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/internal/platform/postgres/pool.go#L35-L46) requires the application name. Add a typed worker constructor using the same validation, identity, primary, TLS, SCRAM and privilege checks. Keep default PUBLIC routine grants revoked. Use a distinct worker secret in local setup, probes and releases. An audit-only service may need only a migrator and worker.

### Validate the selected roles

The release declares the expected runtime roles for each owner. Check the union of command requirements, with a separate secret for each login. Orders uses `orders_app` and `orders_worker`. Consumer-only Audit can select just `audit_worker` alongside its migrator. Preserve the existing application profile for Stage 3 packages.

[privateHistory](https://github.com/Dankosik/go-zero-backend-template/blob/7ec8983/dev/migrate/history.go#L141-L154) currently calls has_schema_privilege by the constructed `_app` name. A missing named role causes a lookup error. Resolve the declared roles, fail on any missing required login and check migration isolation for each. Check unexpected grants, ownership, memberships and PUBLIC defaults even when `_app` is intentionally absent. Exercise both the worker-only success and a deliberately missing required role. Provisioning, the role constructors, manifest admission, smoke setup and verification must agree.

| Identity | Positive case | Negative case |
| --- | --- | --- |
| Operator | Provision roles, database, schemas, CONNECT and rotation | No runtime administrative login |
| `orders_migrator` | DDL, ledger, River and Goose upgrades, object grants | Never serve buyer traffic |
| `orders_app` | Draft writes, receipt lookup and real transactional enqueue | No DDL, DELETE, queue maintenance or migration journal |
| `orders_worker` | Claim, finish, retry, schedule, rescue, leadership and only required business projections | No DDL, ownership, unrelated tables or other databases |
| `audit_worker` | Inbox, audit, gaps, quarantine and follow-up only if selected | No access to Orders data |
| Recovery operator | Inspect or authorize narrowly scoped repairs with an audit trail | No unrestricted recovery endpoint on the buyer API |

### Candidate enqueue permissions

[riverpgxv5 insert SQL](https://github.com/riverqueue/river/blob/v0.51.2/riverdriver/riverpgxv5/internal/dbsqlc/river_job.sql#L278-L337) uses nextval, `ON CONFLICT DO UPDATE SET kind = river_job.kind` and returns the job row. Even a normal insert without configured uniqueness uses this path. [PostgreSQL INSERT privileges](https://www.postgresql.org/docs/18/sql-insert.html) require permissions for read and update expressions.

Start qualification with schema and `river_job_id_seq` usage, INSERT on the required job columns, necessary SELECT, column UPDATE on `kind`, execution of required routines including `river_job_state_in_bitmask` and actual notification access. Verify the resolved client SQL with the final default privileges. These candidate grants still require qualification. A column grant may also let the application change a pre-existing kind. If the product cannot trust that authority, qualify further database restrictions or revisit publication storage.

[River migration 004](https://github.com/riverqueue/river/blob/v0.51.2/riverdriver/riverpgxv5/migration/main/004_pending_and_more.up.sql#L23-L24) drops the notification trigger and `river_job_notify()`. Do not grant or require that removed function on the final schema. Inspect the routines the pinned version actually uses, including the bitmask function and the client's notification path. Test the real application insertion with and without the candidate column grant. Verify it still cannot delete jobs, rewrite payloads, change job state or maintain queues.

Exercise worker DML on `river_job`, `river_queue`, `river_leader` and every actually used service object, routine and sequence. Include normal execution, crash rescue, cancellation, retry, scheduling, leadership transfer, queue cleanup and completed retention. Check effective inherited and default rights and deny changes to original arguments where the selected API permits. Confirm wrong identity, owner or journal access and cross-service reads fail after upgrade too.

[River's default reindexer](https://github.com/riverqueue/river/blob/v0.51.2/client.go#L367-L370) introduces additional maintenance privileges. Qualify an explicit non-nil empty `ReindexerIndexNames` slice (`[]string{}`) for a restricted worker. A nil slice enables defaults. Leave required index maintenance to the PostgreSQL owner. Check [Reindexer](https://github.com/riverqueue/river/blob/v0.51.2/internal/maintenance/reindexer.go) and [PostgreSQL REINDEX](https://www.postgresql.org/docs/18/sql-reindex.html).

On failure preserve every applied version and the external approval record. Stop incompatible writers, investigate the actual database and use a later corrective migration. Never automatically run Down.
