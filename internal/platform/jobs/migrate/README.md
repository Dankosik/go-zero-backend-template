# River and Mail schema migrations

[Durable jobs](../README.md) · [PostgreSQL migrations](../../postgres/migrate/README.md) · [Mail enqueue](../../mail/enqueue/README.md) · [Mail recovery](../../mail/recover/README.md)

Pass `River{}` to `migrate.Options.River` in the separate migration command. Pins River v0.51.2 `main` (target 8, upstream Up SQL hashes), applies native per-version migrations under the outer Goose lock before service SQL, and checks history, objects, and grants.

* **Grants:** Copy [schema.sql](schema.sql) as `migrations/NNNNN_river.sql` (`_river.sql` suffix required). Its `DO` block derives `<owner>_worker` and optional `<owner>_app` from `current_database()`, gated on explicit `USAGE` on `app` (no cluster-global leak), granting `riverGrants` ([river.go](river.go)).
* **River (`Verify`):** Contiguous `app.river_migration`, all River tables/sequences/types/functions/unique index, exact `aclexplode` grants for `Roles` (`app,worker`/`worker`).
* **Mail (`VerifyPostconditions`, [mail.go](mail.go)):** Whenever `app.mail_deliveries` or `app.mail_delivery_recovery` exists, checks both tables (owner, logged), columns/defaults, PK/UK/FK, validated non-deferrable checks (pending + reconciliation invariants), 4 indexes, and `aclexplode` grants for `Roles`. Missing/extra rights (e.g. worker `INSERT (status)`, `PUBLIC`, `WITH GRANT OPTION`) fail `migration_postconditions`. Keep `to_regclass` for both tables + product tables/views in `verify.sql`.
