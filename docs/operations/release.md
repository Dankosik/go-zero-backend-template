# Backend handoff

[Service owner](../decisions/007-release.md) delivers tested software, runtime inputs, and runbooks; deployment owner approves and runs it. No production publisher or offline recipient ships here.

## Select the scope

* Select source, deps, and checks via [developer workflow](../development/README.md); verify the product's exact command set (Standalone needs no DB/cache/broker/secrets; Quotes needs Rates; delivery changes affect producers, workers, readers, recovery).
* Run [repository checks](../../tests/README.md) and [image check](../../dev/smoke_image.sh) on the target revision. Separately test product images, config, migrations, and peer groups for startup refusal, valid/invalid ops, peer loss/recovery, shutdown/cleanup, and committed worker effects.

## Identify what ran

Authenticate the release evidence package (stop on failures, missing scope, or mismatches; keep failed attempts private without raw logs/secrets):

* **Provenance:** source revision, target package, tool versions, platform, CI run/attempt, test results, [security checks](../../SECURITY.md).
* **Immutable identity:** tested platform digest (never mutable tags or rebuilds; multi-platform indexes differ), executable identity, non-secret settings, matching peer identities.
* **Compatibility & legal:** [compatibility policy](../../tests/compatibility/README.md) + [notices and corresponding source](#retrieve-corresponding-source).

## Configure and operate

* **Containers & runtime:** Build via [`build/Dockerfile`](../../build/Dockerfile) and run per [`build/README.md`](../../build/README.md). Mount config read-only, restrict secrets, keep anonymous examples on loopback, run protected APIs per [protected runtime](README.md#protected-service-runtime). Probe HTTP `/livez`/`/readyz`, gRPC health, and committed worker effects separately; drain with `TERM` per [lifecycle](README.md#lifecycle).
* **Stores & brokers:** Provision PostgreSQL via [migration package](#postgresql-artifacts) + separate runtime credentials (infra owns stores, ACLs, TLS, backups, recovery capacity). Supply Valkey key scope + ACL. Agree JetStream streams, replication, retention, consumers, filter subjects, start points, delivery limits, permitted replies. Local fixtures grant no operational access.
* **Messaging:** Retain supported job/event examples, routes, reader versions; check queues, leader registration, expiry, retry, rescue; define redrive authority, recoverable histories, external reconciliation via [Messaging release record](../../tests/messaging-release.md).
* **Monitoring:** Follow [signals and dashboards](README.md#signals-and-dashboards) and [diagnostics](diagnostics.md) (app owner supplies rules + tested thresholds; infra operates monitoring, routing, escalation, response; local examples install no prod dashboards).

### Retrieve corresponding source

* List every linked module from tested app and migrator binaries, including separately versioned nested River modules.
* Keep licenses, notices, and a recipient-verified route for covered source (including modifications).
* Distribution owner reviews MPL-2.0 coverage, `replace` directives, non-Go components, base packages, and bundled/separate servers.

### PostgreSQL artifacts

Run `just check-migrations`, compare applied files vs target ledger, and rehearse [migrate](../../internal/platform/postgres/migrate/) on fresh DBs and [populated upgrades](../../tests/data.md#schema-upgrade-rehearsal).

* **Goose SQL rules:** Goose owns transactions per ordinary file. Wrap dollar-quoted functions / `DO` blocks in unindented `-- +goose StatementBegin` / `-- +goose StatementEnd` (semicolon before closing directive; quoted text may hold `/*`, semicolons, tx keywords; no block comments outside quotes). Use `-- +goose NO TRANSACTION` before `-- +goose Up` only for one `CREATE INDEX CONCURRENTLY` or `CREATE UNIQUE INDEX CONCURRENTLY` on an `app` table with a simple unqualified name; reserve `DROP INDEX` / `REINDEX` for operator maintenance.
* **Packaging & manifest:** Build dedicated migrator, check `--plan` vs union of runtime roles + River config, package binary + migrations + `verify.sql` (Jobs/Events keep extension subdir and bind `check` + `extension_check` per [release mode](../../internal/platform/postgres/migrate/README.md#release-mode)); bind manifest to approved revision & app image; store manifest digest outside package & DB.
* **Provisioning & execution:** Provision cluster, SCRAM roles, withheld `CONNECT`, and `DATA_*` per [trust setup](../development/trust.md#1-provision-postgresql-and-run-migrations) and [migrate README](../../internal/platform/postgres/migrate/README.md) over a direct/session-affine path. Verify all DB-sharing commands match one owner profile, independently authenticate manifest digest & binary, reject stale inputs, and serialize rollout per DB from the read-only migration dir:

```sh
./migrate --release "$revision" "$image_digest" "$manifest_digest"
```

* **Cutover:** Inspect journal, admitted hashes, objects, grants, and `verify.sql` (runs even with 0 pending SQL; each returns one `true`; local mode omits manifest; advisory lock releases pre-approval). Grant runtime `CONNECT` after first approval; verify readiness + write/read under app creds before opening traffic. Keep applied SQL, source records, and manifest on failure; never substitute rebuilt bytes.
* **Interruption recovery:** Confirm prior session ended and advisory lock is free; verify `migrations.release_file` matches admitted filenames, hashes, and manifest identities, and `migrations.goose_db_version` is an exact prefix from `0`; inspect catalog and affected rows. Resume the exact package only on full agreement; else preserve journal and restore a verified copy in isolation.

### Rollback and repair

* **Open transaction:** Failed ordinary migrations roll back their own changes while earlier commits and admission records remain; inspect both ledgers + catalog before retrying identical bytes, and re-observe authoritatively after uncertain connections.
* **Compatible app:** Stop writers and restore prior digest/config only while it still reads every stored field and receipt; the first incompatible write closes this window even if an old column remains.
* **Schema correction:** Prefer forward corrective migrations over automatic `Down`. Replacing a pending file stops rollout and requires operator-reviewed repair of the admitted plan (runner refuses silent substitution).
* **Concurrent index:** Inspect relation, definition, predicate, uniqueness, dependencies, `indisvalid`, `indisready`, `indislive` (never infer success from name). Invalid unique indexes still affect writes; valid indexes missing their version block the next run. Drop residue via `DROP INDEX CONCURRENTLY` and retry unchanged file only with no dependent constraints/writers and approved rebuild cost; else preserve enforcement and obtain an owner repair plan.
* **Lost state:** Fence writes, restore backup + WAL in isolation, reconcile obligations, keys, grants, and subsequent writes, authorize recovery, invalidate cache namespaces (fixture upgrades give no RPO/RTO).
* **Missing/conflicting delivery:** Fence stale writers, maintenance, redrive, sends; restore complete owner DB (jobs/Inbox, effects, quarantine, recovery progress); compare exports vs retained stream generations and provider refs; recover original bytes, ID, route; hold disputed/expired/uncertain cases; log actor, attempt, budget, reason, affected outcomes; reopen in bounded steps after reconciliation and capacity checks.

## Deployment approval

* Independently authenticate protected source revision, run/attempt, artifact digest, and matching config (passing backend checks never authorize deployment).
* Review deps, advisories/exceptions, provider integrations, secrets/certs, RTO/RPO; test actual predecessor and rollback cutoff before enabling incompatible writes.
* Verify destination digests, signatures, and attestations with registry owner; stop on version conflict, unexpected digest, or missing proof.
* Retain current and prior verified images, trust material, config, and recovery records for the support window. Roll back only to a compatible reader; else fence writes and repair forward.
