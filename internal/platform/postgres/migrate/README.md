# Apply one service's migrations

Copy the PostgreSQL, endpoint and secretfile packages. Keep the [migration command](../../../../examples/invitations/cmd/migrate/main.go) separate from the API. Supply your database owner, runtime roles, ordered Goose SQL and a read-only `verify.sql` that returns exactly one row with a single boolean `true`. Check the constraints and effective grants your service needs. Provision the database and logins before running migrations.

The command runs in the directory containing `migrations/` and `verify.sql`. Set `DATA_ADDRESS`, `DATA_CA_FILE` and `DATA_PASSWORD_FILE` for the direct PostgreSQL endpoint and the owner's `_migrator` login. Use a clean environment without ambient `PG*` variables.

```sh
cd examples/invitations
go build -o ./migrate ./cmd/migrate
./migrate --plan
./migrate --check < migrations/00001_invitation.sql
./migrate
```

The first local run on an empty Invitations database reports `applied=2`. A second run verifies the same history and reports `applied=0`. Use five-digit, increasing file versions. Leave applied files unchanged. Keep transaction control with Goose. The only supported `NO TRANSACTION` migration creates one concurrent index in `app`.

For River, copy [jobs/migrate](../../jobs/migrate/README.md) and follow the [Jobs command](../../../../examples/invitations/jobs/cmd/migrate/main.go). Use `worker` alone or `app` followed by `worker`. Keep the base files in place. The command sets `Extension` to `jobs` or `events` and reads the selected directory's `migrations/` and `verify.sql` as well. The runner orders all sources by version, rejects duplicate versions before applying SQL and requires both queries to return one true value in the same read-only transaction. Include the `_river.sql` grant migration (copy [jobs/migrate/schema.sql](../../jobs/migrate/schema.sql) verbatim). The same locked session applies River before service SQL and checks both histories and privileges.

During final verification (every CLI and `--release` run, or any Go call with `VerifyFile` set), the runner also verifies standard platform tables automatically in the same read-only transaction: `app.request_receipt` (exact `aclexplode` grants for `<owner>_app` only, primary key, single unique index, standard columns and core constraints) and, via [jobs/migrate.River](../../jobs/migrate/mail.go), `app.mail_deliveries` and `app.mail_delivery_recovery` (columns, defaults, keys, validated check constraints, indexes and exact `aclexplode` grants for the declared `Roles`). Keep business tables, mail source views, lock anchors, domain-specific grants and table-presence assertions in `verify.sql`. Local Go callers that omit `VerifyFile` to seed an older historical schema skip final postcondition checks.

## Release mode

Build the migration executable once. Extend its `--plan` JSON with `owner`, `target` (`owner/command`), `revision` (40 lowercase hex digits), `image`, `binary`, `check` and an ordered `files` array. Use SHA-256 digests with the `sha256:` prefix for the image, executable and exact verification SQL bytes. Each file entry has a numeric `version`, a `name` and a prefixed `sha256` digest of the original SQL. See the [release test](../../../../tests/messaging/database/migration_test.go) for a worked example.

For a split directory, keep the extension under its command-selected name. List the files from both migration directories in one version sequence using their original filenames. Bind the base `verify.sql` with `check` and the selected extension's `verify.sql` with `extension_check`. Each digest covers the exact bytes of one file. Omit `extension_check` for single-directory releases.

Place the approved `manifest.json` beside `migrations/`. Supply its digest and release identities from the approval record.

```sh
./migrate --release "$REVISION" "$IMAGE_DIGEST" "$MANIFEST_DIGEST"
```

The local command refuses a manifest. Release mode binds the executable, plan and SQL to it. After interruption, inspect `migrations.release_file`, the Goose journal, any pending concurrent index and River history before resuming the same release. A failed verification can leave committed changes. Preserve the history and resolve discrepancies before admitting writers.

Go callers can pass [Options](migrate.go) to `Run`. The runner owns one session and sets a 30-second context deadline. A local Go caller without an extension can omit `VerifyFile` to seed an older schema without running the product query. Release mode always requires it. The count covers confirmed Goose steps only. On failure inspect the database before retrying and keep raw driver errors out of public logs.
