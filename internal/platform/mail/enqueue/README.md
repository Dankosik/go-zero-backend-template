# Mail delivery enqueue

[Transactional mail](../README.md) · [Mail recovery](../recover/README.md) · [River migrations](../../jobs/migrate/README.md) · [PostgreSQL migrations](../../postgres/migrate/README.md)

`RecordTx` commits a durable delivery record in `app.mail_deliveries` and a `mail_send_v1` River job in the `mail` queue on the caller's `pgx.Tx`. `AccessSQL` verifies the runtime login's River and `INSERT` column privileges at startup and readiness.

## Portable schema and verification

Copy [schema.sql](schema.sql) directly into `migrations/` alongside [jobs/migrate/schema.sql](../../jobs/migrate/schema.sql) (named `NNNNN_river.sql`) and [mail/recover/schema.sql](../recover/schema.sql) for fresh databases. Never edit already-applied migrations in an existing database; append additive migrations instead.

`schema.sql` derives runtime roles from `current_database()` at migration time and gates grants on explicit `USAGE` on `app` (avoiding cluster-global role leakage in worker-only databases):

| Database role profile | `INSERT` (7 enqueue columns) on `app.mail_deliveries` | `SELECT`, `UPDATE` (16 state columns) on `app.mail_deliveries` |
| --- | --- | --- |
| `app,worker` (local mail) | `<owner>_app` (from `enqueue/schema.sql`) and `<owner>_worker` (from `recover/schema.sql` for `reissue`) | `<owner>_worker` |
| `worker` (event-driven mail) | `<owner>_worker` | `<owner>_worker` |

When final verification runs (every CLI and `--release` run), [jobs/migrate.River](../../jobs/migrate/mail.go) automatically checks both `app.mail_deliveries` and `app.mail_delivery_recovery` for ownership, logged storage, columns, defaults, primary/unique/foreign keys, validated non-deferrable check constraints (including the pending invariant), required indexes, and exact `aclexplode` grants for the declared `Roles`. Any missing column privilege or extra privilege—such as `INSERT (status)` on the worker, `PUBLIC` access, or `WITH GRANT OPTION`—fails with `migration_postconditions`.

In the service's own `verify.sql`, assert that both Mail tables exist and keep only product-owned checks (business tables, mail source view, lock anchors, and domain grants):

```sql
SELECT to_regclass('app.mail_deliveries') IS NOT NULL
AND to_regclass('app.mail_delivery_recovery') IS NOT NULL
-- plus service-specific view and business table checks
```
