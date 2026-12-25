# PostgreSQL

[Catalog](../README.md) · [ADR 011](../../../docs/decisions/011-postgres.md) · [Durability decisions](../../../docs/decisions/005-delivery-profile.md) · [Database choices](../../../docs/technology.md#postgresql-profile) · [Migrations](migrate/README.md)

Use [pool constructor](pool.go) and [migration runner](migrate/README.md) with explicit SQL/grants ([disposable example](../../../tests/data.md)). Service names are permanent once objects or grants exist.

## What runs

| Principal | Responsibilities and limits |
| --- | --- |
| Operator | Run [provisioning](../../../deploy/postgres.sql) once on fresh cluster; owns DB + `app`/`migrations`; restricts neighboring DBs, sockets, HBA, backups; inspects partial creation pre-retry. |
| `SERVICE_migrator` | Separate SCRAM login + [one-shot command](../../../examples/invitations/cmd/migrate/main.go); owns created objects (`migrations.goose_db_version`); grants column access in same migration; keeps default `EXECUTE` on new routines revoked (audit existing functions). |
| `SERVICE_app` | Connects post-grants; [pool](pool.go) + `app`-qualified SQL; no DDL, schema creation, temp objects, journal access, extra memberships, or broad future grants. |
| `SERVICE_worker` | `NewWorkerPool` with dedicated SCRAM secret + API target checks; only required business projections and queue grants. |

### Use an application login

Open pool pre-listen under one startup deadline ([Invitations](../../../examples/invitations/internal/app/server.go); SQL in [Create](../../../examples/invitations/internal/svc/postgres.go), [Get](../../../examples/invitations/internal/svc/invitation.go)). Check catalog types on empty tables; readiness tests writable primary, real projection (incl. filter cols), and `INSERT` on each field incl. server-derived IDs (ping passes post-revoke). Grant only [used ops](../../../examples/invitations/migrations/00002_authorization.sql) (table grants override column revokes); run [verify.sql](../../../examples/invitations/verify.sql) in [release mode](../../../docs/operations/release.md#postgresql-artifacts) even on no-ops. Serving apps never run DDL.

Supply deadlines explicitly via [local.OperationContext](../runtime/config.go) (or `correlation.OperationContext`), `postgres.WorkContext`, `postgres.Acquire`/`postgres.Observer`, and `postgres.Write` (no universal wait/write timeout):

```go
op, cancel := local.OperationContext(parent, writeTimeout)
defer cancel()
work, stop := postgres.WorkContext(op, commitReserve)
defer stop()

db := postgres.Observer{Pool: pool, Message: "payments postgres", MapError: mapPaymentError}
conn, err := db.Acquire(work, acquireTimeout, slowAcquireThreshold)
if err != nil {
    return AcceptedPayment{}, "", err
}
defer conn.Release()

lookupStart := time.Now()
if saved, err := idempotency.Lookup(work, conn, scope); err == nil {
    replayed, err := replay(work, conn, actor, saved, req)
    conn.Release()
    if err := db.Observe(work, "replay", lookupStart, err); err != nil {
        return AcceptedPayment{}, "", err
    }
    return replayed, idempotency.OutcomeReplayed, nil
} else if !errors.Is(err, pgx.ErrNoRows) {
    conn.Release()
    return AcceptedPayment{}, "", db.Observe(work, "lookup", lookupStart, err)
}

res, err := postgres.Write(op, conn, commitReserve, db.Report, func(ctx context.Context, tx pgx.Tx) (startResult, bool, error) {
    return save(ctx, tx, actor, scope, req)
})
if err != nil {
    return AcceptedPayment{}, "", err
}
return res.accepted, res.outcome, nil
```

* **`Acquire`:** Earlier deadline wins; exhausted budget skips acquire. Separates `postgres.ErrAcquireTimeout` (HTTP 503) from parent `context.Canceled`/`context.DeadlineExceeded` (HTTP 504; parent wins tie; [HTTP contract](../../../docs/contracts/invitations.md#recover-a-submission) prioritizes unknown commit). Non-parent `pool.Acquire` errors (`AfterConnect`, closed pool) classify `Unavailable` (`target`/`connection`/`failed`). Late handoff on expiry releases before `(nil, err)` ([deadline checks](../runtime/operation_test.go), [single-slot handoff](../../../examples/notes/integration/testdata/notes/rename_test.go)).
* **`Write` ([transaction.go](transaction.go)):** Used by [Payments](../../../examples/payments/internal/svc/service.go), [Invitations](../../../examples/invitations/internal/svc/postgres.go), [Inventory](../../../examples/inventory/internal/stock/reserve.go), [Booking](../../../examples/booking/internal/svc/reserve.go), [Notes](../../../examples/notes/internal/notes/rename.go), [Orders cancel](../../../examples/messaging/orders/internal/repository/cancel.go). Read Committed, hardcoded **650 ms** `SET LOCAL lock_timeout`, **750 ms** `SET LOCAL statement_timeout`; checks `work.Err()` pre-commit with `op`; releases `conn` on all exits. Callback `(result, changed bool, err)`: `true` commits, `false` rolls back (replay), error discards. Custom statement budgets or external calls between lookup and write ([Orders draft](../../../examples/messaging/orders/internal/repository/draft.go)) use native `pgx` + `db.Acquire` + `postgres.Rollback`/`Commit`.
* **Diagnostics:** Keep hooks fast (slow acquire logging holds slot). `Write` calls `report` on open tx for successful `begin`/`write` pre-cancel-check (`Observer.Report` suppresses `begin`, emits `write` even if commit fails), releasing `conn` before error/commit/rollback reports. Uses `MapError`, `MapCommit` (keeps commit uncertainty past timeout), and `TechnicalOutcome` for rollback ([blocked cancel](../../../tests/adoption/invitations_faults_test.go): `write/canceled/canceled` then `rollback/unavailable/connection`, returning write error).

| `*pgxpool.Conn` exit path | Release owner |
| --- | --- |
| `Acquire` fails or late handoff races expiry | `postgres.Acquire` releases late handoff before `(nil, err)` |
| Acquire diagnostic panics pre-handoff | `Observer.Acquire` releases slot, propagates panic |
| After `Acquire` returns conn | Caller defers `conn.Release()`; release explicitly pre-lookup report or external call |
| After passing `conn` to `Write` | `Write` rolls back open tx and releases `conn` on return/panic; caller defer is no-op |

### Select and add a worker

Declare runtime role union in migrator: [base](../../../examples/invitations/cmd/migrate/main.go) (`app`), [jobs](../../../examples/invitations/jobs/cmd/migrate/main.go) (`app,worker` + [River migrations](../jobs/migrate/README.md)), `events` (`app,worker`). From root run `go run ./examples/invitations/jobs/cmd/migrate --plan` or `.../events/cmd/migrate --plan`; keep [extension](../../../docs/development/README.md#use-the-selected-extension) beside base migrations, run from `examples/invitations`. DB-sharing commands must match the release manifest plan.

* **Fresh DB:** Pass `-v owner=SERVICE -v roles=app,worker` (or `worker`) to [postgres.sql](../../../deploy/postgres.sql); set SCRAM passwords over protected channel; keep `CONNECT` disabled until grants/postconditions pass, then grant `CONNECT` and verify positive/denied queries.
* **Existing DB:** Verify ledger/grants/compatibility, take recoverable backup, create disabled worker login once (e.g. `ledger`), assign SCRAM password, keep app role + applied SQL intact, append worker grants, follow normal release (reconcile partial provisioning pre-retry):

```sql
BEGIN;
CREATE ROLE ledger_worker LOGIN;
GRANT USAGE ON SCHEMA app TO ledger_worker;
ALTER ROLE ledger_worker IN DATABASE ledger SET search_path = app, pg_temp;
COMMIT;
```

## Endpoint and trust

Copy [endpoint](../endpoint/endpoint.go), [secretfile](../secretfile/secret.go), [tlsroots](../tlsroots/roots.go), [runtime/otelcache](../runtime/otelcache/cache.go). `Address` (`DATA_ADDRESS` for migrations): one approved lowercase DNS name or canonical IP + nonzero port (`db.example.test:5432`, `[2001:db8::10]:5432`); forbid wildcards, URL options, host lists, ambient `PG*`.

Mount explicit CA + process password file only. Require SCRAM-SHA-256 and verified TLS matching DNS/IP SAN (DNS keeps hostname through resolution); each session verifies identity, primary, privileges, `search_path` (changed grants on live sessions need projection checks). Rotation: stage trust, replace processes deliberately, coordinate single-password cutover, verify fresh session per role before retiring old trust, confirm old creds/CA fail; on error halt and restore last authorized files + server settings (never disable verification). Isolated test: `go test -count=1 -tags=integration -run '^TestData$' ./tests/adoption` ([postgres_test.go](../../../tests/integration/testdata/probe/postgres_test.go); test deployment DNS/routing separately).

## Budgets and diagnosis

Restart/rotation/shutdown: [incident procedure](../../../docs/operations/README.md#database-and-cache-incidents). File updates never refresh live pools; graceful close waits for leases; post-kill, reconcile in-flight work pre-retry.

* **Connection math:** Sum pool maxima across overlapping processes (e.g. `4×4 + 1 = 17` for 4 API processes × 4 slots + 1 migration session before workers, listeners, other clients, maintenance); reserve server capacity + headroom once; no idle floor.
* **Invitations trial budgets ([invitations.yaml](../../../examples/invitations/cmd/api/invitations.yaml)):** **1** slot, **500 ms** connect; **3 s** startup, **250 ms** readiness, **2 s** request (**1600 ms** in [atomic edits](../../../tests/data.md#atomic-edits)), **5 s** shutdown; **450 ms** read, **1350 ms** write (**550 ms** commit reserve), **50 ms** response reserve, **50 ms** max acquire wait (skip if reserves don't fit); session **75 ms** lock, **250 ms** statement, **2 s** idle-in-tx (writes override via `SET LOCAL`: **650 ms** lock / **750 ms** statement).
* **Classification:** [`postgres.Classify(ctx, err)`](diagnostics.go) → `(category, safeCause)` (parent cancel/expiry wins; `ErrAcquireTimeout` → `(Unavailable, "deadline")`, distinct from parent `DeadlineExceeded`/SQLSTATE `57014` → `Timeout`; service decides unique conflicts). [`postgres.TechnicalOutcome(ctx, err)`](diagnostics.go) resolves `outcome_unknown`/`aborted` first; log rollback errors separately. `Observer`/`Observe` emits fixed service/phase/[outcome labels](../../../examples/invitations/internal/svc/diagnostics.go) + safe cause (`Observer.Acquire` logs success when `slowThreshold <= 0` or `elapsed >= slowThreshold`, always logs failures once). Never log args, raw driver errors, or secrets.
* **Migration pool (`NewMigrationPool`):** **30 s** job deadline, **35 s** process ceiling, **1 s** lock, **5 s** statement; 1 verified session (loss ends attempt); Goose lock covers admission, River, app SQL, final checks sequentially.
* **River v0.51.2 trust boundary:** Enqueue SQL returns all columns and upserts via `UPDATE (kind)` — trusted producer can read all DB jobs and alter `kind` via SQL (no secrets in payloads; reject if exceeding trust). API cannot alter args/state, delete, or admin queues; worker cannot alter args or maintain indexes (operator owns indexes); recovery on worker login relies on audited logic. See [migrate](migrate/README.md), [jobs/migrate](../jobs/migrate/README.md), [ADR 011](../../../docs/decisions/011-postgres.md), [PostgreSQL artifacts](../../../docs/operations/release.md#postgresql-artifacts). Disposable DB checks (PG 18.7 synthetic histories; not predecessor/lock/capacity proof): `go test -count=1 -tags=integration ./tests/messaging/database`.

## Further boundaries

* **Release failures ([release.md](../../../docs/operations/release.md#postgresql-artifacts), [migrate](migrate/README.md)):** `migration_history` (`goose_db_version`, `release_file`, unrecorded concurrent indexes); `migration_postconditions` (grants/relations/indexes, runs on no-op); `migration_session`/`migration_timeout` (authoritative session/lock state; later success proves no prior rollback).
* **Transactions:** One `pgx.Tx` per atomic write (incl. Inbox/Outbox); no network calls inside lease; never fall back to pool mid-tx; no helper retries business logic, catches panics, writes HTTP, or ACKs. Never expose provisional `RETURNING` data; `40001`/`40P01` abort without auto-retry.
* **Rollback & Commit ([transaction.go](transaction.go)):** Defer `postgres.Rollback(ctx, tx)` post-begin (**100 ms** independent cleanup ctx even post-cancel; returns `pgx.ErrTxClosed` if completed; log other errors separately). Call `postgres.Commit(ctx, tx)` only for new decisions (replays roll back); inspect sentinel before wrapped cause:

| Commit result | Caller responsibility |
| --- | --- |
| `nil` | Return committed decision. |
| `errors.Is(err, postgres.ErrCommitAborted)` | Discard provisional data. Pre-dispatch cancel, driver-confirmed unsent command, rollback tag, rejected deferred constraint, `40001`, `40P01` prove non-commit. |
| `errors.Is(err, postgres.ErrCommitUnknown)` | Reconcile by stable identity before another effect. Lost reply, post-dispatch timeout, `40003`, `08007` stay unresolved without independent proof. |

* **Evolution & proof:** Expand pre-writers, keep old readers rollback-compatible, run `rivermigrate` before dependent Goose SQL (1 owner/table), test API enqueue without `DELETE` and separate worker maintenance grants. Prove key contention, blocked cancel, forced rollback, lost commit reply, pool reuse, and closing pool only after active work stops.
