# PostgreSQL

[Catalog](../README.md) · [Durability decisions](../../../docs/decisions/005-delivery-profile.md) · [Database choices](../../../docs/technology.md#postgresql-profile)

Use pgx and pgxpool for native PostgreSQL access. Use Goose for service migrations. Adopt sqlc when typed queries remove repeated mapping work. Each service owns its schema, indexes, query semantics and concurrency rules.

**Connection contract.** Validate endpoints and pool limits, use verified TLS outside isolated local development, bound acquisition and query time, expose pool pressure and check readiness with the actual application role. Give migrations a separate identity. Keep DDL privileges out of serving processes.

**Transaction contract.** The use case chooses the atomic change. The repository supplies one transaction to every participating write, including Inbox and Outbox. Keep unrelated network calls outside the lease. Roll back uncommitted work with a bounded cleanup context. Never fall back to a pool during an active transaction. On an uncertain commit, reconcile by stable operation identity before allowing another effect.

**Evolution.** Expand schemas before deploying new writers. Keep old readers compatible through rollback. Preserve migration history and order River schema changes alongside Goose migrations with one owner per table. Exercise migrations and privileges on a disposable database. Run rivermigrate before dependent Goose migrations. Test the API enqueue role without DELETE and keep worker maintenance grants separate.

**Proof.** Compete for the same key, cancel during a blocked statement, force a rollback, simulate a lost commit response and verify pool reuse. Close the pool only after active work has stopped.
