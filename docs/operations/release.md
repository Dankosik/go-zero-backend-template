# Backend handoff

The [service owner](../decisions/007-release.md) supplies a tested application, its runtime inputs and operating instructions. The deployment owner approves and runs it. The repository has no production publisher or offline package recipient.

## Select the scope

Use the [development guide](../development/README.md) to select the source, dependencies and checks for a user action. A product builds its own commands and verifies the actual combination. Standalone operates without a database, cache, broker or secrets. Quotes needs Rates. A delivery change can affect producers, workers, readers and recovery commands.

Run the relevant [repository checks](../../tests/README.md) on the revision to hand over. A local integration run exercises processes and disposable dependencies. The [image check](../../dev/smoke_image.sh) covers its selected example. Test the product's actual images, configuration, migration inputs and peer group separately, including startup refusal, valid and invalid operations, peer loss and recovery, termination and cleanup. For a durable worker inspect the committed effect.

## Identify what ran

Retain the source revision, target package, tool versions, platform, run and attempt, actual test results and [security checks](../../SECURITY.md). For each image record the tested platform digest, executable identity and corresponding non-secret settings. Include the matching peers and their identities. An index can contain several platforms. A mutable tag or a fresh rebuild cannot identify which bytes passed.

Review the [compatibility policy](../../tests/compatibility/README.md) for affected callers and readers. Supply [notices and source](#retrieve-corresponding-source) for the actual dependencies. The product owner assembles and authenticates this evidence. Stop on a failed check, missing scope or mismatched artifact. Keep failed attempts for diagnosis without publishing raw logs or secrets.

## Configure and operate

* Use the [Dockerfile](../../build/Dockerfile) with a selected target. Mount the corresponding settings read-only and restrict access to required secrets. Keep anonymous examples on loopback. For a protected API follow the [runtime procedure](README.md#protected-service-runtime).
* Standalone listens on `127.0.0.1:8082`. A `POST /v1/double` with JSON `{"value":5}` returns `{"result":10}`. Quotes listens on port 8080 and calls Rates on 8081. Check HTTP `/livez` and `/readyz` separately. Use the gRPC health service for Rates. Check worker progress through its committed effects. Send TERM and give the process time to withdraw readiness, drain and close. See the [failure and shutdown procedure](README.md#database-and-cache-incidents).
* For PostgreSQL use the [owner's migration package](#postgresql-artifacts) and separate runtime credentials. The infrastructure owner provisions stores, access controls, TLS, backups and recovery capacity. For optional Valkey supply the service's key scope and ACL. For JetStream agree on streams, replication, retention, consumer identities, filter subjects, start points, delivery limits and permitted replies. A local fixture grants no operational access.
* Retain supported job and event examples, routes and reader versions. Check queues, leader registration, expiry, retry and rescue settings. Establish who can redrive, which histories remain recoverable and when external effects must be reconciled. Use the [Messaging release record](../../tests/messaging-release.md) for the applicable workloads.
* The application owner supplies [dashboard and alert requirements](README.md#signals-and-dashboards) for each dependency. Include build identity, readiness, error rates, latency, saturation, queue age, remaining retention and failed deliveries. Supply actionable rules and tested thresholds for the actual deployment. The local examples do not install production dashboards. The infrastructure owner supplies monitoring, notification routing, escalation and response.

### Retrieve corresponding source

For each distributed application and migrator, identify the linked modules from the tested executable. Keep matching licenses, notices and a verified route for obtaining covered source, including modifications. Test that route as a recipient. Include separately versioned nested River modules when present. The distribution owner reviews MPL coverage, replacements, non-Go components, base packages and separately operated or bundled servers.

### PostgreSQL artifacts

Run `just check-migrations` for the template SQL. Compare applied files against the target's actual ledger. Rehearse the [migration runner](../../internal/platform/postgres/migrate/) against a disposable database to verify Goose execution and the resulting objects.

Goose owns the transaction for each ordinary file. Put each dollar-quoted function or `DO` statement between unindented `-- +goose StatementBegin` and `-- +goose StatementEnd` lines. Terminate it with a semicolon before the closing directive. Quoted text may contain `/*`, semicolons and transaction keywords. Keep block comments out of the surrounding SQL. Use `-- +goose NO TRANSACTION` before `-- +goose Up` only for one `CREATE INDEX CONCURRENTLY` or `CREATE UNIQUE INDEX CONCURRENTLY` on an `app` table with a simple unqualified index name. Reserve `DROP INDEX` and `REINDEX` for operator maintenance.

Build the owner's separate migration command. Check its `--plan` output against the union of runtime roles and the required River configuration. Package the executable, ordered migrations and verification files together. For Invitations Jobs or Events, keep the selected subdirectory and [bind both queries](../../internal/platform/postgres/migrate/README.md#release-mode) with `check` and `extension_check`. For release mode supply the manifest binding these inputs to the approved revision and application image. The product build owns that correspondence. Rehearse both a fresh database and a [populated upgrade](../../tests/data.md#schema-upgrade-rehearsal).

On a fresh cluster the operator runs [postgres.sql](../../deploy/postgres.sql) with `psql -X -v owner=invitations -v roles=app -f deploy/postgres.sql`, issues separate SCRAM passwords and withholds application CONNECT. Supply `DATA_ADDRESS`, `DATA_CA_FILE` and `DATA_PASSWORD_FILE` only to the migration job, using the migrator password. Use a direct or session-affine path. Preserve the approved manifest digest outside the package and the database.

Before rollout compare every command sharing the database against the same owner profile. Authenticate the manifest digest and executable independently. Reject stale inputs. Serialize rollout per database. In the verified read-only migration directory use the operator-provided migration login.

```sh
./migrate --release "$revision" "$image_digest" "$manifest_digest"
```

Inspect the journal, admitted hashes, object definitions, role grants and verification result. The command runs each selected `verify.sql` even with no pending SQL. Require one true value from each. Local mode uses the source directory without a release manifest. The SQL advisory lock ends before the operator decision. After first approval the operator issues `GRANT CONNECT ON DATABASE invitations TO invitations_app` and checks readiness and an actual write and read under application credentials before opening traffic. Keep applied SQL, source records and the release manifest on failure. Never substitute freshly compiled bytes for the tested binary.

After an interruption confirm the old session has ended and its advisory lock is free. Compare `migrations.release_file` with the admitted filenames, hashes and manifest identities. Verify that applied rows in `migrations.goose_db_version` are an exact prefix starting with zero. Inspect the catalog and affected rows. Resume the same approved package only when these observations agree. A missing or inconsistent history requires investigation. Preserve the journal and restore a verified copy in isolation before attempting repair.

### Rollback and repair

* **Open transaction.** A failed ordinary migration rolls back its own changes. Earlier commits and the admission records remain. Inspect both ledgers and the catalog before retrying the same bytes. An uncertain connection outcome requires a new authoritative observation.
* **Compatible application.** Stop new writers and restore the previous digest and configuration while it can still read every stored field and outstanding receipt. The first incompatible write closes this window, even if an old column still exists.
* **Schema correction.** Prefer a later corrective migration for an already applied step. Never apply automatic Down. If a pending file itself needs replacement, stop rollout and require an operator-reviewed repair of the admitted plan. The runner refuses to silently substitute it.
* **Concurrent index.** Inspect the relation, definition, predicate, uniqueness, dependencies and indisvalid, indisready and indislive. An invalid unique index can still affect writes. An index without its version blocks the next run even when valid. If there are no dependent constraints or writers and rebuild cost is approved, remove only that residue using DROP INDEX CONCURRENTLY, then retry the unchanged file. Otherwise preserve enforcement and obtain an owner repair plan. Never infer success from the name.
* **Lost state.** Fence writes, restore a backup and WAL to an isolated cluster, reconcile surviving obligations, keys, grants and subsequent writes, then authorize recovery. Invalidate previous cache namespaces. A fixture upgrade gives no recovery point or recovery time guarantee.
* **Missing or conflicting delivery.** Fence stale writers, maintenance, redrive and external sends. Restore the complete owner database including jobs or the Inbox, effects, quarantine and recovery progress. Compare owner exports with retained stream generations and provider references. Recover the original bytes, ID and authorized route. Hold disputed, expired and uncertain cases for an explicit outcome. Record the actor, attempt, budget, reason and affected outcomes. Reopen in bounded steps after reconciliation and capacity checks.

## Deployment approval

The deployment owner authenticates the protected source revision, successful run and attempt, artifact identity and matching configuration through an independently trusted channel. Review the tested digest and dependencies, current advisories and exceptions, provider integrations, secrets, certificates and recovery objectives. Test the actual predecessor and rollback cutoff before enabling incompatible writes. A successful backend check cannot authorize deployment.

For an approved release, verify destination digests, required signatures and attestations with the registry owner. Stop on any version conflict, unexpected digest or missing proof. Keep current and previous verified images, trust material, configuration and recovery records for the support window. Roll back only to a compatible reader. Otherwise fence writes and repair forward.
