# ADR 011 — Service-owned PostgreSQL data and schema releases

**Accepted for the local data profile.** Service owners approve schema and transaction changes. Operators control provisioning, release order, credentials and recovery. This extends [003](003-distribution.md), [005](005-delivery-profile.md) and [007](007-release.md). The [build boundary](010-build.md) and [local network policy](009-repository.md) still apply.

## Decision

Give each service a database. The operator owns the database and schemas `app` and `migrations`. A stable migration login owns the objects it creates there. Each migration grants specific operations on specific objects to the runtime login. Use direct logins without administrative attributes or additional memberships. Check each connection and audit effective privileges after changes, including inherited defaults on new objects.

Configure [one approved DNS or IP endpoint](../../internal/platform/postgres/README.md#endpoint-and-trust) per pool. Preserve the configured identity for TLS verification through DNS resolution. Require an explicit CA and a role-specific SCRAM password for application, worker and migration sessions. Reject ambient `PG*` settings and connection fallbacks. Operators control DNS, network access, certificate issuance and rotation. Verify fresh connections under each login during replacement because existing sessions can survive credential changes.

Open only the resources the operation needs. On partial startup failure close the dependencies already opened. The [Notes checks](../../tests/data.md#services-and-dependencies) exercise PostgreSQL and cache separately and together. Readiness for authoritative writes is independent of the optional display cache.

Use one native pgx pool per process, role and purpose. The service defines its atomic operation. Its adapter passes the same `pgx.Tx` to each participating write. An operation that promises safe replay records the accepted outcome in that transaction. Readiness checks the required projection under the serving login. Startup never applies schema changes.

Share [bounded rollback and commit classification](../../internal/platform/postgres/transaction.go) across owners. Keep admission, receipt replay, independent outcome checks and retry policy with the service. Follow the [transaction contract](../../internal/platform/postgres/README.md#further-boundaries) before interpreting a deadline as a refusal. A lost commit reply requires reconciliation under the original identity.

Check replay columns and lookup keys at startup and on readiness probes. A service that can replay local receipts stays ready during a peer outage. Before taking deliveries, check the worker's required grants, including quarantine updates. Missing permissions at startup stop the whole command, including other queues registered in that process. Release verification alone cannot detect a later change to grants.

The [standard receipt](../../internal/platform/idempotency/README.md) uses a PostgreSQL unique key to elect the writer across replicas. The service supplies scope and intent comparison. After a conflict, read the winner in a new Read Committed statement on the same transaction. Keep specialized receipts with the service when the business row elects the winner.

Ship a separate Goose command only with the PostgreSQL selection. An operator admits one immutable release per database, including source, application digest, migrator and ordered SQL. Run it before admitting new writers. The session that runs the SQL holds the advisory lock. Check the actual history, schema and permissions and rehearse both readers and writers across the rollback window. Until there is a previous release the [data checks](../../tests/data.md) use a fixture. A rehearsal cannot authorize a production release.

For the [local worker profile](../../internal/platform/postgres/README.md#select-and-add-a-worker), declare the union of runtime logins per database. A worker-only owner needs no application login. Each process uses a separate pool for its own role. Budget these pools across replicas, plus one session for the release and the independent connections required for listening and operations. Keep login secrets separate.

When jobs are selected, the approved manifest includes the native River line, pinned module version, ordered SQL hashes and target. Admit initial history and application inputs in one transaction. Run River migrations with per-version commits, then service-owned Goose SQL, then verify both histories and grants. One verified pgx session holds the outer Goose lock across these phases. Session loss ends the attempt. Resume the same approved release after inspecting the persisted prefix. An incompatible history or missing proof requires operator reconciliation.

## Alternatives and consequences

In the pinned go-zero release, `SingleFlight` shares a result only during overlapping calls in one process. `LockedCalls` serializes calls in that process and runs each function. Neither stores a decision for a restarted replica or gives a waiter independent cancellation.

The pinned go-zero `sqlx.TransactCtx` passes a `Session` backed by `database/sql` and converts panic to error. River participants require the original native pgx transaction. The pinned `pgx.BeginFunc` fits simple work that can use the same context for begin, commit and rollback. A canceled request can leave that context unusable for cleanup. The [single-session exercise](../../tests/data.md#atomic-edits) requires a bounded rollback and successful reuse. The [Inbox exercise](../../tests/adoption/testdata/messaging/services/audit/internal/consumer/transaction_test.go) checks the database from a second session. The [subscriber test](../../tests/resilience/subscriber_test.go) observes the broker action for a confirmed abort and an unknown commit.

The [release check](../operations/release.md#postgresql-artifacts) compares the migration executable to its Linux build and binary scan, verifies its notices and binds the manifest from packaging to the image smoke result. A missing proof stops the handoff. Deployment approval and signing belong to the operator.

Before each pending file the Goose provider acquires its session lock and checks for existing objects under any pending concurrent index name. Repeating this check with UpByOne prevents a prior file in the same batch from masking a different definition through IF NOT EXISTS. A valid index with no matching version still requires operator reconciliation.

Goose groups statements but permits SQL that takes over its transaction. The [runner](../../dev/migrate/main.go) ignores quoted content and line comments when checking top-level commands and identifying the single supported concurrent index. It executes the original bytes through Goose. Keep syntax and migration lint in the packaging step. Operators handle index drops and reindexing separately because a pending create's name alone cannot establish recovery for those operations.

The [source check](../../dev/migrations.py) requires an unchanged migration prefix for every owner under `services/`. A migration's version, full filename and bytes are part of its identity. Descriptions can repeat across different versions. Preserve the original files when adding an unrelated capability and choose a new version above the existing sequence.

Template fixtures under `tests/adoption/` start with disposable databases. Their schemas can evolve in place. The check still requires each fixture owner, ordered migration names, exact committed contents and Squawk 2.75.0 lint of each Up section. Once adopted under `services/`, the product owns an append-only history.

An independent build supplies its command, role plan, revision and image digest to [the same packager](../operations/release.md#postgresql-artifacts). Only the template needs command discovery. Compare the selected roles with the migration plan and preserve the externally approved manifest. The runner verifies the exact executable, ordered SQL and product postconditions on every release. Local development mode omits the product query.

The [Invitations example](../../tests/data.md#durable-invitations) separates release verification of keys, ownership and effective grants from the application's startup checks of bound types and capabilities. Readiness repeats the projection and grant checks, including predicates and server-derived values. A unique tenant, principal and request key protects this example against a second insertion. It supplies no replay decision. A future receipt implementation must choose one winner inside the original transaction and reconcile text actor IDs with the selected receipt schema.

[The runner](../../dev/migrate/history.go) records each admitted version, name, hash and first admitting manifest before applying SQL. On an empty database it creates both the source ledger and Goose's initial journal row inside a single transaction using the Goose store. The checked object list and owner-supplied verification query accompany the release. Preserve the externally approved manifest even after a failed attempt. The owner's ability to change database objects makes this an audit aid, never an independent trust root.

A subcommand in every service would simplify packaging but ship DDL code in the request process. A separate lock connection can disappear while DDL continues. A shared application schema couples releases, privilege changes and recovery across services. Independent databases keep the application contract local. Backup and failover on a shared server still need a cluster recovery plan.

The pinned River insertion path requires SELECT on job rows and UPDATE on the kind column even for an ordinary enqueue. This permits a trusted service login to change kinds through direct SQL. The worker owns queue DML with explicit column grants, while database operators retain index maintenance. The [database exercise](../../tests/messaging/database) checks these grants, native migration interruption, mutual exclusion and recovery. Revisit the queue choice if the service cannot accept these rights.

On a failed rollout stop new writers and preserve applied history. Restore a compatible binary only while it understands all current data and obligations. Correct the schema with a later migration. For lost data fence writes, restore a copy in isolation, reconcile later changes and privileges, then choose a recovery point with the owner. Never run automatic Down.

Revisit this decision if ownership, transaction boundaries, release serialization or recovery history changes. See the [operator procedure](../../internal/platform/postgres/README.md) and [verification matrix](../../tests/data.md) for what the current profile exercises.
