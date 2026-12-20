# PostgreSQL

[Catalog](../README.md) · [Durability decisions](../../../docs/decisions/005-delivery-profile.md) · [Database choices](../../../docs/technology.md#postgresql-profile)

The [product guide](../../../dev/templates/product.md#select-postgresql) covers a fresh export. [ADR 011](../../../docs/decisions/011-postgres.md) fixes the ownership and recovery rules. The [disposable example](../../../tests/data.md) includes an editable ServiceContext, startup, readiness and a parameterized query. Keep service names permanent once objects or grants exist.

## What runs

| Principal | Responsibilities and limits |
| --- | --- |
| Operator | Run [provisioning](../../../deploy/postgres.sql) once on a fresh cluster. Own the database and both schemas. Restrict neighboring databases, administrative sockets, HBA and backups separately. Inspect partial creation before retrying. |
| SERVICE_migrator | Use a separate SCRAM login and the [one-shot command](../../../dev/migrate/main.go). Own created objects, including migrations.goose_db_version. Explicitly grant column access in the same migration. Keep global default EXECUTE on new routines revoked. Audit existing functions separately. |
| SERVICE_app | Connect only after initial grants are ready. Use the [pool](pool.go) and explicit app-qualified SQL. No schema creation, temporary objects, journal access, additional memberships or broad future grants. |

Use numeric loopback, a single endpoint and a CA file that verifies the server's IP SAN. Keep PG-prefixed environment variables out of the service and job. The constructor rejects conflicting settings, invalid credentials and fallbacks. Each new session checks actual identity, primary status, privileges and search path. A changed grant on an old connection needs a real projection check. Test a new connection during rotation, replace processes deliberately and then retire the previous credentials and trust. A single password change can require a coordinated cutover.

## Budgets and diagnosis

See the [incident procedure](../../../docs/operations/README.md#database-and-cache-incidents) for restart, rotation and shutdown. An updated file alone does not refresh the credentials or trust in an existing pool. Check new connections with both positive and negative controls. Graceful close waits for every lease. If the process is killed, reconcile in-flight work before authorizing a second effect.

Start with four slots per application process and one for the migrator. Budget old and new processes, other clients, maintenance and reserved slots against the actual primary limit. Measure under the target workload. No floor forces idle connections. The example allows 500 ms per connection, a two-second startup, 150 ms for readiness, 50 ms for Acquire within a 450 ms operation and a 50 ms response reserve under the parent deadline. Application sessions use 75 ms lock, 250 ms statement and two-second idle transaction timeouts. These are local trial values.

Compare acquired, idle and constructing counts with cancellations, empty-pool wait time and per-phase results. Inspect active sessions and blockers privately. Never log query arguments, raw driver errors or credentials. A timeout does not establish that a server operation stopped.

The migration command uses a 30-second job deadline, 35-second process ceiling, one-second lock and five-second statement timeouts. The lock guard uses the Goose store to create its journal and zero version before Up checks for pending files. Each SQL application holds the session lock. Release ordering belongs to the operator. On target refusal check identity and privileges before another attempt. On a SQL failure inspect the ledger and catalog, preserve committed data, stop the rollout and recover with the prior compatible binary or a later correction.

## Further boundaries

The [schema release procedure](../../../docs/operations/release.md#postgresql-artifacts) uses two protected tables. Goose records applied versions, ordered by journal id. The separate release_file ledger records the immutable source prefix, including approved but unapplied files. A clean initialization creates both under one transaction. Only the exact version sequence starting at zero with every row applied is eligible. A missing, duplicate, reordered, false or unknown entry, a replaced file or unverified earlier installation stops the release. An older installation without evidence requires manual reconciliation before adoption.

On migration_history inspect both journals and unrecorded concurrent indexes. For migration_postconditions verify each application grant, relation and index under the owner contract. Both checks run even on a no-op release. For migration_session or migration_timeout inspect the authoritative session and lock state before any new attempt. A later successful invocation cannot prove rollback of the first one.

The [edit exercise](../../../tests/data.md#atomic-edits) uses explicit Read Committed. Waiting on a conflicting key includes the winner's durable commit. Give this write up to 1350 ms within a 1600 ms request. Reserve 550 ms for COMMIT and limit transactional lock waits to 650 ms and statements to 750 ms with SET LOCAL. A shorter parent deadline still wins. The pool and read settings are unchanged. Give rollback up to 100 ms under an independent cleanup context after cancellation, release the lease and report cleanup failure separately. A rollback-only result, an unsent commit or a recognized rejected deferred constraint proves this attempt did not commit. SQLSTATE 40001 and 40P01 abort the whole transaction. No automatic retry is installed. Unknown errors after dispatch, including 40003 and 08007, require reconciliation with the same operation key. Do not expose provisional RETURNING data.

**Connection contract.** Validate endpoints and pool limits, use verified TLS outside isolated local development, bound acquisition and query time, expose pool pressure and check readiness with the actual application role. Give migrations a separate identity. Keep DDL privileges out of serving processes.

**Transaction contract.** The use case chooses the atomic change. The repository supplies one transaction to every participating write, including Inbox and Outbox. Keep unrelated network calls outside the lease. Roll back uncommitted work with a bounded cleanup context. Never fall back to a pool during an active transaction. On an uncertain commit, reconcile by stable operation identity before allowing another effect.

**Evolution.** Expand schemas before deploying new writers. Keep old readers compatible through rollback. Preserve migration history and order River schema changes alongside Goose migrations with one owner per table. Exercise migrations and privileges on a disposable database. Run rivermigrate before dependent Goose migrations. Test the API enqueue role without DELETE and keep worker maintenance grants separate.

**Proof.** Compete for the same key, cancel during a blocked statement, force a rollback, simulate a lost commit response and verify pool reuse. Close the pool only after active work has stopped.
