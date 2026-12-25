# Mail delivery enqueue

[Transactional mail](../README.md) · [Mail recovery](../recover/README.md) · [River migrations](../../jobs/migrate/README.md) · [PostgreSQL migrations](../../postgres/migrate/README.md)

`RecordTx` inserts one `app.mail_deliveries` row and one `mail_send_v1` River job (`mail` queue) on caller's `pgx.Tx`; commit with the business change or roll back. Give each notice a unique `delivery_key` (confirmation and cancellation may share `source_id`). Duplicate `delivery_key` returns `created=false` with no job; roll back if a new notice is required.

Because `<owner>_app` lacks `SELECT` and PostgreSQL [requires `SELECT` on conflict target columns](https://www.postgresql.org/docs/18/sql-insert.html), `RecordTx` uses targetless `ON CONFLICT DO NOTHING`; migration verification therefore rejects extra unique/exclusion constraints that could suppress another notice. `AccessSQL` verifies River and column grants at startup/readiness (not later constraint changes).

## Schema and grants

Copy [schema.sql](schema.sql) with [jobs/migrate/schema.sql](../../jobs/migrate/schema.sql) (`NNNNN_river.sql`) and [mail/recover/schema.sql](../recover/schema.sql) on fresh DBs (append additive migrations on existing ones). Roles derive from `current_database()` gated on `USAGE` on `app`:

| Role profile | `INSERT` (7 enqueue cols) | `SELECT`, `UPDATE` (16 state cols) |
| --- | --- | --- |
| `app,worker` (local) | `<owner>_app` (`enqueue/schema.sql`), `<owner>_worker` (`recover/schema.sql`, `reissue`) | `<owner>_worker` |
| `worker` (event) | `<owner>_worker` (`recover/schema.sql`) | `<owner>_worker` |

Postconditions (`VerifyPostconditions`) live in [River and Mail migrations](../../jobs/migrate/README.md); assert `to_regclass` for both mail tables + product tables/views in `verify.sql`.
