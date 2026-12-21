# S05 — Exercise PostgreSQL and cache behavior directly

[Stage and dependencies](../../roadmap.md#simplify-the-existing-template) · [Source ownership](../../decisions/003-distribution.md) · [Verification](../../../tests/README.md#test-ownership)

**Goal.** A product can use the database and optional display cache examples without exporting a project. Simplify the setup while preserving the database, role, migration and cache failures the tests actually detect.

**Requires.** Start by tracing the current fixture independently. Use [S02](02-contract-generation.md) if the fixture still derives HTTP bindings. [S03](03-command-inventory.md) supplies the command and database role inputs for the build and migration checks. No dependency on the messaging examples.

## Work

- Follow `tests/integration/data_test.go`, `fixture_test.go` and `products_test.go` into `tests/adoption/testdata/notes/`. The lab currently exports a product, creates APIs, renders templates and invokes generation before exercising Notes.
- Replace the export and text transformations with explicit Go and SQL for the smallest observable operation. Reuse the [data checks](../../../tests/data.md), database setup and real service code. Carry only the configuration required by each process. Keep a stateless neighbor independent of credentials and store availability.
- Separate a real populated-schema change from the generator’s old directory layout. Follow `dev/migrate/manifest.go`, `dev/migrations.py` and `tests/integration/upgrade_test.go`. Preserve the distinction between provisioning, migration and runtime credentials. [S12](12-backend-handoff.md) owns the scope of any packaged release.
- Retire combinations that assert only which files or flags the exporter installed. Update `dev/policy/data-tests.txt` and the checks that select and read it in the same change.

**Decision.** Choose the smallest number of fixtures that expose distinct runtime dependencies. A PostgreSQL-only write, optional cache read and independent API need not each have a separate product tree. Retain a cache-only case if it proves independence from SQL.

**Starting check.** The current baseline uses a clean committed tree, pinned tools and disposable Docker resources. See [Data acceptance](../../../tests/data.md) for `go test -count=1 -tags=data -timeout 15m -v ./tests/integration`. Keep the setup independent of the operator’s stores.

## Acceptance

- Exercise a concurrent edit and lost reply against disposable PostgreSQL. Read the stored decision separately. Verify one winning change, no partial write after rollback and correct behavior after restart.
- Apply a migration to populated state. Deny a required grant and demonstrate that the responsible check fails. Exercise an interrupted or inconsistent migration. An ordinary request process cannot apply schema changes.
- Pause Valkey, then recover it. Check bounded fallback, a delayed fill and an authoritative read. The stateless command still works without the stores. A cache outage cannot change a committed decision.
- Exercise the surviving tagged data suite and a relevant image probe. Remove one required assertion in a disposable control and confirm the run cannot report complete coverage.

**Handoff.** Give [S09](09-repository-checks.md) the remaining test and migration inputs. Give [S10](10-remove-generator.md) the list of Notes assets now independent of export. Keep the product’s migration safety independent of template version history.
