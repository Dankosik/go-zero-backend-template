# Apply one service's migrations

Copy `postgres`, `endpoint`, `secretfile`, `tlsroots`; keep [migration command](../../../../examples/invitations/cmd/migrate/main.go) separate from API. Supply owner, runtime roles, ordered Goose SQL, and read-only `verify.sql` returning one row with single boolean `true` (checking constraints and grants). Provision DB and logins first.

Run in the directory containing `migrations/` and `verify.sql` with `DATA_ADDRESS`, `DATA_CA_FILE`, `DATA_PASSWORD_FILE` (direct endpoint, `<owner>_migrator`, clean env with no ambient `PG*`):

```sh
cd examples/invitations
go build -o ./migrate ./cmd/migrate
./migrate --plan
./migrate --check < migrations/00001_invitation.sql
./migrate
```

First Invitations run reports `applied=2`; second reports `applied=0`.

* **Files:** 5-digit increasing versions; never edit applied files; keep tx control in Goose. Only supported `NO TRANSACTION` migration creates one concurrent index in `app`.
* **Extensions & River:** Split dirs (`Extension: "jobs"` or `"events"`, e.g. [Jobs command](../../../../examples/invitations/jobs/cmd/migrate/main.go)) use `Roles` `worker` or `app,worker`, keep base files, and include `_river.sql` ([jobs/migrate/schema.sql](../../jobs/migrate/schema.sql)). Runner merges both `migrations/` by version, rejects duplicate versions pre-run, applies native River before service SQL in one locked session, and requires both `verify.sql` queries to return `true` in one read-only tx.
* **Postconditions:** Final verification (every CLI/`--release` run, or Go with `VerifyFile`) automatically checks `app.request_receipt` in the same read-only tx (`aclexplode` grants for `<owner>_app` only, PK, single unique index, standard columns, core constraints) plus River/Mail via [jobs/migrate](../../jobs/migrate/README.md). Keep product tables, source views, lock anchors, domain grants, and table-presence checks in `verify.sql`.

## Release mode

Build executable once; extend `--plan` JSON into `manifest.json` beside `migrations/` ([migration_test.go](../../../../tests/messaging/database/migration_test.go)):

* Fields: `owner`, `target` (`owner/command`), `revision` (40 lowercase hex), `image`, `binary`, `check` (`sha256:` digests of image, binary, base `verify.sql`), optional `extension_check` (`sha256:` of extension `verify.sql`; omit for single-dir), ordered `files` (`{version, name, sha256}` across base + extension in one sequence using original filenames).

```sh
./migrate --release "$REVISION" "$IMAGE_DIGEST" "$MANIFEST_DIGEST"
```

Local mode refuses manifests; release mode binds binary, plan, SQL. After interruption or failed verification (committed changes may remain), see [PostgreSQL artifacts](../../../../docs/operations/release.md#postgresql-artifacts) to inspect `migrations.release_file`, Goose journal, pending concurrent indexes, and River history before resuming.

**Go API (`Run(Options)` in [migrate.go](migrate.go)):** Owns 1 session with **30s** deadline; count covers confirmed Goose steps only. Local non-extension callers may omit `VerifyFile` to seed older schemas (skips final checks); release mode requires it. Inspect DB before retry; keep raw driver errors out of public logs.
