# Backend handoff

The [service owner](../decisions/007-release.md) supplies a tested application, its runtime inputs and operating instructions. The deployment owner approves and runs it. The repository has no production publisher or offline package recipient.

## Select the scope

For local development use `just run standalone` or [run a smoke test](../../deploy/README.md) with `just smoke standalone`. These commands accept an editable checkout. For a handoff use a clean commit, full history, [locked tools](../../dev/README.md) and an isolated Linux amd64 runner with the [image prerequisites](../../build/README.md#verification).

```sh
just list-targets --json
just audit-tools
just verify-images standalone/standalone
```

Choose the target from the plan. The optional target selects all its RPC peers and, for a database command, the other database commands of that owner with their peers. Standalone operates without a database, cache, broker or secrets. Quotes needs Rates. Omit the target to verify every image. Cross-platform runs under emulation supply local development evidence only.

* Image verification builds isolated contexts and starts the actual Linux manifests after [scanning them](../../SECURITY.md#repository-checks). It checks startup refusals, normal and invalid operations, applicable dependencies, termination and cleanup. Read the selected [smoke cases](../../deploy/README.md#what-runs) for precise assertions. A ticker result cannot qualify a durable worker.
* A shared dependency, runtime or contract change can affect other callers. Use the [repository checks](../../tests/repository.md) for affected consumers. For the entire repository use `just pr BASE_SHA` with a distinct ancestor. The full run also checks contracts, source and tool dependencies, named tests, SQL history, direct Linux builds and their agreement with the images. Keep these records with the same tested commit. Image verification alone makes no claim about those checks.
* Each invocation replaces `out/reports`. Use a successful, complete run. Preserve the records before another run. A failed stage, a missing required assertion or a failed cleanup blocks handoff. Keep the failed attempt for diagnosis and retry from a clean checkout. Never assemble proof from unrelated attempts.

## Identify what ran

In `out/reports/`, follow `inputs.json` to the commit and tree, then read the selected commands, roles, modes, data dependencies and peers in `plan.json`. Full runs add `checks.json`, `tools.json` and `compatibility.json`. Review the actual source and [compatibility policy](../../tests/compatibility/README.md) for changes that affect callers.

For each selected command `S/C`, retain `images/S/C/`, the applicable [notices](#retrieve-corresponding-source), source revision, configuration and security reports. The [image records](../../build/README.md#verification) distinguish the OCI index digest, Linux amd64 executable manifest, runtime configuration digest and executable hash. Preserve the original index, including its provenance, and its referenced objects. A rebuild can change the index. The temporary loopback registry and its tag go away after verification.

The [evidence check](../../dev/evidence.py) verifies the local graph and the application layer, compares source and YAML hashes against the tested commit, and joins the tested manifest to `security.json`, the Syft and SPDX inventories and `smoke.json`. Each API smoke record has a `peers` object keyed by command ID. Check each peer’s `id`, `ref`, `digest`, `config` and `config_sha256` against the provider and require both `peer-outage` and `peer-recovery`. Commands with no peers record an empty object. Role, startup and shutdown observations remain on the command itself. The driver also scans the reports for secrets. Do not share logs, credentials, private paths or unreviewed metadata.

## Configure and operate

* Start `/app -f /config/service.yaml` as UID and GID 65532. Mount the matching `services/S/etc/C.yaml` read-only there. The examples accept only local, anonymous loopback traffic. Never expose them to public traffic. Supply an authenticated profile, identities, certificates, trust roots, approved endpoints, secret files and network policy before changing that boundary.
* Standalone listens on `127.0.0.1:8082`. A `POST /v1/double` with JSON `{"value":5}` returns `{"result":10}`. Quotes listens on port 8080 and calls Rates on 8081. Check HTTP `/livez` and `/readyz` separately. Use the gRPC health service for Rates. Check worker progress through its committed effects. Send TERM and give the process time to withdraw readiness, drain and close. See the [failure and shutdown procedure](README.md#database-and-cache-incidents).
* For PostgreSQL use the [owner's migration package](#postgresql-artifacts) and separate runtime credentials. The infrastructure owner provisions stores, access controls, TLS, backups and recovery capacity. For optional Valkey supply the service's key scope and ACL. For JetStream agree on streams, replication, retention, consumer identities, filter subjects, start points, delivery limits and permitted replies. A local fixture grants no operational access.
* Retain supported job and event examples, routes and reader versions. Check queues, leader registration, expiry, retry and rescue settings. Establish who can redrive, which histories remain recoverable and when external effects must be reconciled. Use the [Messaging release record](../../tests/messaging-release.md) for the applicable workloads.
* The application owner supplies [dashboard and alert requirements](README.md#signals-and-dashboards) for each dependency. Include build identity, readiness, error rates, latency, saturation, queue age, remaining retention and failed deliveries. Supply actionable rules and tested thresholds for the actual deployment. The local examples do not install production dashboards. The infrastructure owner supplies monitoring, notification routing, escalation and response.

### Retrieve corresponding source

`security.json` in the report root lists the notices and their SHA-256 digests. For each shipped application keep `notices/S/C/` alongside its image. Its `images/S/C/security.json` identifies the executable and linked Go dependencies. If the migrator ships, retain `notices/_tools/dev/migrate/` and the matching binary record in the root `security.json`.

Recipients can read River source directly under each applicable notice directory in `github.com/riverqueue/`. Find modules by their `go.mod` directives, including separately versioned nested modules. A package directory such as `rivermigrate/` can contain the source for the River root module. Preserve licenses, hidden files and these retrieval instructions.

The check compares each original River module with its linked Go `h1` checksum, excluding separately versioned nested modules from the parent. Missing source, omitted notices and module replacements block that path. The distribution owner reviews MPL coverage, modifications, non-Go components, base packages and separately operated or bundled servers. Provide matching source for reviewed modifications before distribution.

### PostgreSQL artifacts

Use `go run ./dev/migrate --check < path/to/migration.sql` to check the same source restrictions as the release binary. After committing the SQL, run `just check-migrations BASE_SHA` to compare history against the selected base and run Squawk. The deployed job needs neither Python nor Squawk. Rehearse the package on a disposable database to verify Goose execution and the resulting objects.

Goose owns the transaction for each ordinary file. Put each dollar-quoted function or `DO` statement between unindented `-- +goose StatementBegin` and `-- +goose StatementEnd` lines. Terminate it with a semicolon before the closing directive. Quoted text may contain `/*`, semicolons and transaction keywords. Keep block comments out of the surrounding SQL. Use `-- +goose NO TRANSACTION` before `-- +goose Up` only for one `CREATE INDEX CONCURRENTLY` or `CREATE UNIQUE INDEX CONCURRENTLY` on an `app` table with a simple unqualified index name. Reserve `DROP INDEX` and `REINDEX` for operator maintenance.

An [independent product](../development/README.md#persist-invitations-in-postgresql) supplies the command ID, the union of runtime roles in the order shown by `go run ./dev/migrate --plan invitations`, the committed revision and the digest from the corresponding application build. The product build must establish that correspondence. Keep `.tools/` ignored if downloading the pinned Squawk. Use a clean Git checkout, a new destination outside it and the preceding approved product commit as `base`. Only a first release can use an empty base.

```sh
set -eu
export GOWORK=off GOENV=off GOTOOLCHAIN=local GOFLAGS=''
revision=$(git rev-parse HEAD)
python3 -IB dev/migrations.py check "$base"
manifest_digest=$(python3 -IB dev/migrations.py package-product invitations/api app \
  "$revision" "$image_digest" "$dest")
```

The template's `package TARGET DIGEST DEST` uses its command inventory. Both paths produce one format. For a template database command keep `images/S/C/migration/` with the separate static Linux amd64 migrator, manifest, ordered SQL and verification query. The manifest binds the target, revision, application image, executable, SQL, query, required roles and optional River module, line and migrations. Compare the package with the scan subject and the manifest digest recorded by both the image and the smoke run. The [probe](../../deploy/README.md#data-commands) runs these exact inputs against a fresh database. Expansion of a populated database needs its own evidence.

On a fresh cluster the operator runs [postgres.sql](../../deploy/postgres.sql) with `psql -X -v owner=invitations -v roles=app -f deploy/postgres.sql`, issues separate SCRAM passwords and withholds application CONNECT. Supply `DATA_ADDRESS`, `DATA_CA_FILE` and `DATA_PASSWORD_FILE` only to the migration job, using the migrator password. Use a direct or session-affine path. Preserve the approved manifest digest outside the package and the database.

Before rollout compare every command sharing the database against the same owner profile. Authenticate the manifest digest and executable independently. Reject stale inputs. Serialize rollout per database. In the verified read-only migration directory use the operator-provided migration login.

```sh
./migrate "$owner" --release "$revision" "$image_digest" "$manifest_digest"
```

Inspect the journal, admitted hashes, object definitions, role grants and verification result. A local `./migrate "$owner"` run from the source directory can report `applied=0` without executing `verify.sql`. Release mode requires one true value even with no pending SQL. The SQL advisory lock ends before the operator decision. After first approval the operator issues `GRANT CONNECT ON DATABASE invitations TO invitations_app` and checks readiness and an actual write and read under application credentials before opening traffic. Keep applied SQL, source records and the release manifest on failure. Never substitute freshly compiled bytes for the tested binary.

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
