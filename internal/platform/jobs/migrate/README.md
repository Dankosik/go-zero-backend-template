# River and Mail schema migrations

[Durable jobs](../README.md) · [PostgreSQL migrations](../../postgres/migrate/README.md) · [Mail enqueue](../../mail/enqueue/README.md) · [Mail recovery](../../mail/recover/README.md)

Pass `River{}` to `migrate.Options.River` in the service's separate migration command. `River` pins the River v0.51.2 `main` migration line, applies native per-version River migrations inside the outer Goose session lock before service SQL, and verifies River history, objects and grants.

## Portable River grants

Copy [schema.sql](schema.sql) directly into the service's `migrations/` directory as `NNNNN_river.sql` (the `_river.sql` suffix is required by the runner). Its `DO` block derives `<owner>_worker` and optional `<owner>_app` from `current_database()`, gating each role on explicit `USAGE` on `app` so worker-only databases never leak grants to cluster-global roles, and grants the exact privileges enforced by `riverGrants` in [river.go](river.go). No role placeholders need editing.

## Automatic postcondition checks

* **River (`Verify`):** verifies contiguous `app.river_migration` history, all River tables/sequences/types/functions/unique index, and exact `aclexplode` grant parity against the declared `Roles` (`app,worker` or `worker`).
* **Mail (`VerifyPostconditions`):** when final verification runs and either `app.mail_deliveries` or `app.mail_delivery_recovery` exists, verifies both tables, all columns and defaults, primary/unique/foreign keys, all validated non-deferrable check constraints (including the pending delivery and reconciliation evidence invariants), all four indexes, and exact `aclexplode` grant parity for the declared `Roles`. Services only keep `to_regclass('app.mail_deliveries') IS NOT NULL AND to_regclass('app.mail_delivery_recovery') IS NOT NULL` plus their own business table and mail-source view checks in `verify.sql`.
