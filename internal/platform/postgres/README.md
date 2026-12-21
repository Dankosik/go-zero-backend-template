# PostgreSQL

[Catalog](../README.md) · [Durability decisions](../../../docs/decisions/005-delivery-profile.md) · [Database choices](../../../docs/technology.md#postgresql-profile)

Use the [connection constructor](pool.go) and [migration runner](../../../dev/migrate) with explicit service SQL and grants. [ADR 011](../../../docs/decisions/011-postgres.md) fixes the ownership and recovery rules. The [disposable example](../../../tests/data.md) includes startup, readiness and a parameterized query. Keep service names permanent once objects or grants exist.

## What runs

| Principal | Responsibilities and limits |
| --- | --- |
| Operator | Run [provisioning](../../../deploy/postgres.sql) once on a fresh cluster. Own the database and both schemas. Restrict neighboring databases, administrative sockets, HBA and backups separately. Inspect partial creation before retrying. |
| SERVICE_migrator | Use a separate SCRAM login and the [one-shot command](../../../dev/migrate/main.go). Own created objects, including migrations.goose_db_version. Explicitly grant column access in the same migration. Keep global default EXECUTE on new routines revoked. Audit existing functions separately. |
| SERVICE_app | Connect only after initial grants are ready. Use the [pool](pool.go) and explicit app-qualified SQL. No schema creation, temporary objects, journal access, additional memberships or broad future grants. |
| SERVICE_worker | Use `NewWorkerPool` with a dedicated SCRAM secret. Apply the same target checks as the API. Grant only the business projections and queue operations this service needs. |

### Use an application login

The [Invitations command](../../../tests/adoption/invitations/internal/app/server.go) opens the pool before listening, under one startup deadline. Keep the product's SQL with [Create](../../../tests/adoption/invitations/internal/svc/postgres.go) and [Get](../../../tests/adoption/invitations/internal/svc/invitation.go). On an empty table, check types in the catalog before accepting traffic. On readiness, test a writable primary, a real projection including filter columns, and INSERT on each field including server-derived IDs. Ping alone can succeed after a grant is withdrawn.

Grant the API only the [operations it uses](../../../tests/adoption/invitations/migrations/00002_authorization.sql). A table-level grant can still authorize a revoked column. The [release query](../../../tests/adoption/invitations/verify.sql) checks both, along with logged storage, ownership, required keys, extra unique indexes, types, nullability and constraints against empty values and zero UUIDs. Run that audit in [release mode](../../../docs/operations/release.md#postgresql-artifacts) even when no migration is pending. The application never runs DDL.

Use [local.OperationContext](../local/config.go) for a request that must leave the caller time to reply. Give [postgres.Acquire](pool.go) the remaining work context and the maximum wait for a slot. The service supplies both limits.

```go
ctx, cancel := local.OperationContext(parent, readTimeout)
defer cancel()
conn, err := postgres.Acquire(ctx, pool, acquireTimeout)
if err != nil {
    return err
}
defer conn.Release()
return read(ctx, conn)
```

The earlier deadline wins. An exhausted budget skips acquisition. If pgx hands out a connection as the wait expires, Acquire returns it to the pool and reports an error with a nil connection. The caller owns a successful lease. See the [deadline checks](../local/operation_test.go) and [late handoff on a real single-slot pool](../../../tests/adoption/testdata/notes/services/notes/cmd/notes/rename_test.go).

For writes, subtract the commit reserve from the operation deadline before acquiring. Use the resulting work context through the last mutation. Commit with the operation context. Invitations reports 503 when only the acquire wait expires and 504 when the work deadline expires before commit. The [HTTP contract](../../../api/invitations.md#recover-a-submission) gives an unknown commit priority over either timeout.

### Select and add a worker

The default PostgreSQL selection keeps the application login alone. With a database-backed worker commit `services/SERVICE/postgres.json` with the union of command roles. For example, use `{"roles":["app","worker"],"river":true}` for shared jobs, or `{"roles":["worker"],"river":false}` for a standalone subscriber. Inspect the migration plan with `go run ./dev/migrate --plan SERVICE`. The release manifest binds this role list to the selected command, image and SQL. Every command sharing the database must agree on the same plan.

On a **fresh** installation pass `-v roles=app,worker` or `-v roles=worker` alongside `-v owner=SERVICE` to [postgres.sql](../../../deploy/postgres.sql). Assign a separate password to each login over a protected channel. Keep runtime CONNECT disabled until the grants and postconditions pass. Grant CONNECT only to the selected logins and check their first real queries and denied operations.

On an **existing** application database, first verify the previous ledger, grants and application compatibility. Take a recoverable backup. As operator, add the missing worker login while keeping its access to the database disabled. For a database called `ledger`, execute these steps once in that database.

```sql
BEGIN;
CREATE ROLE ledger_worker LOGIN;
GRANT USAGE ON SCHEMA app TO ledger_worker;
ALTER ROLE ledger_worker IN DATABASE ledger SET search_path = app, pg_temp;
COMMIT;
```

Give it a new SCRAM password. Keep the application role and every applied SQL file intact. Append the new worker grants to the service migrations and use the same release procedure as for a new database. Reconcile any partially completed provisioning before retrying.

## Endpoint and trust

Copy the [endpoint parser](../endpoint/endpoint.go) with the pool. Set `Address` to one approved lowercase DNS name or canonical IP with a nonzero port, such as `db.example.test:5432` or `[2001:db8::10]:5432`. Use `DATA_ADDRESS` for the migration job. Keep wildcard addresses, URL options, host lists and `PG*` environment variables out of both processes.

Mount an explicit CA file and only the password file for that process. Every connection requires SCRAM-SHA-256 and verified TLS. The certificate must include the configured DNS name or IP in its subject alternative names. A DNS target keeps its name through resolution. Each new session checks identity, primary status, privileges and search path. A changed grant on an old connection needs a real projection check.

For rotation, stage the new trust and replace processes deliberately. Coordinate a cutover for a single password. Verify a fresh session under each required role before retiring old trust. Check that the old credentials and CA fail on new connections after cutover. If the new session fails, stop rollout and recover the last authorized files and compatible server settings together. Never disable verification to reconnect.

Run `go test -count=1 -tags=data -run '^TestPostgresDNS$' ./tests/integration` for the [isolated rotation test](../../../tests/integration/postgres_dns_test.go). It resolves two names to the same loopback address through a private hosts file. Verify deployment DNS and routing separately.

## Budgets and diagnosis

See the [incident procedure](../../../docs/operations/README.md#database-and-cache-incidents) for restart, rotation and shutdown. An updated file alone does not refresh the credentials or trust in an existing pool. Check new connections with both positive and negative controls. Graceful close waits for every lease. If the process is killed, reconcile in-flight work before authorizing a second effect.

Sum the pool maxima of all overlapping processes. Four API processes with four slots each plus one migration session need up to 17 ordinary connections before workers, listeners, other clients and maintenance. Allow for server-reserved capacity and operational headroom once. Confirm the budget under the target workload. No floor forces idle connections.

The [Invitations settings](../../../tests/adoption/invitations/testdata/cmd/api/invitations.yaml) use one slot to expose saturation. They allow three seconds for startup, 250 ms for readiness, two seconds per request and five seconds for shutdown. Reads have up to 450 ms. Writes have up to 1350 ms including 550 ms for commit. Reserve 50 ms for the response and bound acquisition to 50 ms inside the remaining work budget. Skip acquisition if the reserves cannot fit. Connection creation can continue for up to 500 ms. Application sessions use 75 ms lock, 250 ms statement and two-second idle transaction timeouts. The write transaction adjusts its own limits as described [below](#further-boundaries). These are local trial values.

Compare acquired, idle and constructing counts with cancellations, empty-pool wait time and [per-phase results](../../../tests/adoption/invitations/internal/svc/diagnostics.go). A slot under construction and a leased slot can both cause an acquisition deadline. Inspect active sessions and blockers privately. Never log query arguments, raw driver errors or credentials. A timeout does not establish that a server operation stopped. Keep rollback failures separate from the primary result. A connection loss during commit takes precedence over a wrapped timeout.

The migration command uses a 30-second job deadline, 35-second process ceiling, one-second lock and five-second statement timeouts. `NewMigrationPool` admits one verified PostgreSQL session. Losing that session ends the attempt. The Goose session lock covers admission, River, each application migration and final checks. The native driver and Goose borrow that session sequentially. Release ordering belongs to the operator. On target refusal check identity and privileges before another attempt.

### River schema release

The [module](../../../go.mod) pins River and riverpgxv5 to v0.51.2. The manifest binds line `main`, target 8 and the ordered upstream Up SQL hashes. The tool commits the initial Goose journal and source ledger before creating any River objects. Native River then applies each version in its own transaction before dependent application SQL. Version 4 adds the enum value used in version 6. Keep these commit boundaries. Goose owns the service grants, including the additive `NNNNN_river.sql`. The reported applied count covers Goose files only.

After an interruption keep writers on the compatible generation. Preserve the approved manifest and every applied version. Inspect the Goose journal, admitted hashes, `app.river_migration` ordered by version, actual relations, indexes and grants from a fresh session. The first four River versions predate the line column. Resume the same approved package only after the history agrees with the catalog. A source change, hole, downgrade, unexpected line or damaged prefix requires operator reconciliation. Resolve incompatible changes through a later corrective migration. Never automatically apply Down.

River's enqueue SQL returns all job columns and uses an upsert that requires UPDATE on `kind`. A trusted producer can therefore read all jobs in its own database and could change an existing kind through direct SQL. Keep payloads free of secrets. Reject this integration where that authority exceeds the trust boundary. The API cannot change existing arguments or state, delete jobs or administer queues. The worker can enqueue, claim, retry, finish, lead and clean up rows. It cannot change arguments or run table maintenance. The operator owns index maintenance. A recovery command using the same worker login relies on operator authorization and audited application logic. That login has the underlying DML rights.

Run `go test -count=1 -tags messaging ./tests/messaging/database` in the template for the [disposable PostgreSQL checks](../../../tests/messaging/database). They use synthetic histories and an isolated PostgreSQL 18.7 server. They do not prove compatibility of a deployed predecessor, production lock duration or capacity.

## Further boundaries

The [schema release procedure](../../../docs/operations/release.md#postgresql-artifacts) uses two protected tables. Goose records applied versions, ordered by journal id. The separate release_file ledger records the immutable source prefix, including approved but unapplied files. A clean initialization creates both under one transaction. Only the exact version sequence starting at zero with every row applied is eligible. A missing, duplicate, reordered, false or unknown entry, a replaced file or unverified earlier installation stops the release. An older installation without evidence requires manual reconciliation before adoption.

On migration_history inspect both journals and unrecorded concurrent indexes. For migration_postconditions verify each application grant, relation and index under the owner contract. Both checks run even on a no-op release. For migration_session or migration_timeout inspect the authoritative session and lock state before any new attempt. A later successful invocation cannot prove rollback of the first one.

The [edit exercise](../../../tests/data.md#atomic-edits) uses explicit Read Committed. Waiting on a conflicting key includes the winner's durable commit. Give this write up to 1350 ms within a 1600 ms request. Reserve 550 ms for COMMIT and limit transactional lock waits to 650 ms and statements to 750 ms with SET LOCAL. A shorter parent deadline still wins. The pool and read settings are unchanged. Give rollback up to 100 ms under an independent cleanup context after cancellation, release the lease and report cleanup failure separately. A rollback-only result, an unsent commit or a recognized rejected deferred constraint proves this attempt did not commit. SQLSTATE 40001 and 40P01 abort the whole transaction. No automatic retry is installed. Unknown errors after dispatch, including 40003 and 08007, require reconciliation with the same operation key. Do not expose provisional RETURNING data.

**Connection contract.** Validate endpoints and pool limits, use verified TLS, bound acquisition and query time, expose pool pressure and check readiness with the actual application role. Give migrations a separate identity. Keep DDL privileges out of serving processes.

**Transaction contract.** The use case chooses isolation, deadlines and the atomic change. Pass one native `pgx.Tx` to every participating write, including Inbox and Outbox. Keep unrelated network calls outside the lease. Never fall back to a pool during an active transaction.

After a successful begin, defer [`postgres.Rollback(ctx, tx)`](transaction.go) on the same transaction. It uses a fresh 100 ms cleanup budget even when the caller has canceled. A completed transaction returns `pgx.ErrTxClosed`. Record other cleanup failures separately from the work result. Returning an existing receipt can end with rollback of the read transaction. Use `postgres.Commit(ctx, tx)` only for a new decision.

| Commit result | Caller responsibility |
| --- | --- |
| `nil` | Return the committed decision. |
| `errors.Is(err, postgres.ErrCommitAborted)` | Discard provisional data. Cancellation before dispatch, a driver-confirmed unsent command, a rollback command tag, 40001 and 40P01 establish that this attempt did not commit. |
| `errors.Is(err, postgres.ErrCommitUnknown)` | Reconcile by stable identity before allowing another effect. A lost reply, 40003 and 08007 remain unresolved without independent evidence. |

Inspect the outcome before checking the wrapped driver cause. A timeout after dispatch can hide a committed write. The owner can recognize a specific rejected constraint or verify the stored result separately. No helper retries business logic, converts panic, sends an HTTP response or acknowledges a delivery.

**Evolution.** Expand schemas before deploying new writers. Keep old readers compatible through rollback. Preserve migration history and order River schema changes alongside Goose migrations with one owner per table. Exercise migrations and privileges on a disposable database. Run rivermigrate before dependent Goose migrations. Test the API enqueue role without DELETE and keep worker maintenance grants separate.

**Proof.** Compete for the same key, cancel during a blocked statement, force a rollback, simulate a lost commit response and verify pool reuse. Close the pool only after active work has stopped.
