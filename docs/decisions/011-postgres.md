# ADR 011 — Service-owned PostgreSQL data and schema releases

## Decision

Isolate relational state per service and separate schema management strictly from request serving:

* **Database and role separation:** Give each stateful service its own database and four distinct privilege boundaries:
  * *Cluster operator:* Provisions databases, schemas, logins, network rules, and backups; never used by running apps.
  * *Migrator role:* Runs out-of-band DDL, owns created objects, and grants explicit least-privilege table/column rights; never serves user traffic.
  * *Application role:* Connects only after migrations and postconditions pass; runs application DML without DDL, temp objects, or migration-ledger access.
  * *Worker role:* Uses a dedicated login and pool scoped strictly to required queue and business projections.
* **Native transactions and explicit uncertainty:** Use one native `pgx` pool per process, role, and purpose over verified TLS and SCRAM authentication, enforcing target-role and schema invariants on pool startup and applying bounded, configurable connection, lock, statement, and idle-in-transaction timeouts with safe defaults. Services define atomic boundaries on a single transaction—never opening a second pool connection or making network calls inside an active transaction. Classify commit failures explicitly into confirmed rollback versus commit-unknown so callers reconcile uncertain commits by idempotency key rather than assuming rollback.
* **Idempotency receipts:** Elect a single winning writer via scoped database uniqueness; under Read Committed isolation, a losing concurrent transaction reads the committed winner in a subsequent statement and compares semantic intent before replaying or rejecting.
* **Out-of-band serialized migrations:** Ship versioned SQL migrations and postcondition verification queries embedded inside a separate one-shot migrator command—never run DDL during API or worker startup and never link migration engines into request-serving binaries. Lint migration DDL statically in CI, and execute migrations under a single verified database session holding an advisory lock across applied-migration checksum verification, job-queue schema updates, append-only SQL migrations, invalid-index checks, and postcondition verification (including on no-op runs).

## Reusing platform SQL

Copy each selected platform schema or grant as a complete, newly numbered service migration at assembly time. Commit that snapshot and embed it in the migrator. This keeps the plan and the checksum ledger on the same files, with no second version registry or dependency on a later platform release. Keep a single service sequence across all inputs. Install tables before their grants and enable the River migration hook before granting queue access.

Select producer rights explicitly. A local mail worker reads and updates deliveries created by the application. An event subscriber that creates deliveries also needs permission to insert them. Pair the selected rights with the matching platform privilege checks and the service's own schema checks on every run. When a table already exists, retain its original migration, adopt checks directly and append only the necessary corrections. Never replay a creation script or regenerate a historical snapshot.

## Rejected alternatives and trade-offs

* **Framework SQL wrappers and ORMs:** Rejected because wrapping `database/sql` hides native transaction handles required by transactional job enqueues and obscures constraint and commit classification.
* **Automatic down migrations:** Rejected in favor of append-only expand-contract migrations and forward corrective fixes; rollback of application binaries is safe only while the predecessor still understands every written row and obligation.
* **Shared application schemas:** Rejected because sharing tables across services couples schema releases, grants, and disaster recovery.
* **Startup DDL and separate lock connections:** Rejected because request-serving binaries must not hold DDL rights, and a separate lock connection can drop while DDL continues executing.
* **Revisit when:** Transactional poolers (requiring disabled prepared-statement caching and poll-only workers), cross-row serializable anomalies, or stricter queue-table privilege boundaries alter the database profile.

[Operations](../operations/README.md) · [Release handoff](../operations/release.md)
