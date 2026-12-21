# S05 — Exercise PostgreSQL and cache behavior directly

[Stage and dependencies](../../roadmap.md#simplify-the-existing-template) · [Source ownership](../../decisions/003-distribution.md) · [Verification](../../../tests/README.md#test-ownership)

**Goal.** A product can use the database and optional display cache examples without exporting a project. Simplify the setup while preserving the database, role, migration and cache failures the tests actually detect.

## Current checks

Follow the [data checks](../../../tests/data.md) for [Notes](../../../tests/adoption/testdata/notes), [populated changes](../../../tests/integration/upgrade_test.go) and [required results](../../../dev/policy/data-tests.txt). Use only disposable stores. Keep operator, migrator and runtime privileges separate.

[Original task and baseline](https://github.com/Dankosik/go-zero-backend-template/blob/3beb9adac128105c42d15b5507f4b24c1a3def1a/docs/roadmap/simplification/05-data-and-cache.md)

## Acceptance

- Exercise a concurrent edit and lost reply against disposable PostgreSQL. Read the stored decision separately. Verify one winning change, no partial write after rollback and correct behavior after restart.
- Apply a migration to populated state. Deny a required grant and demonstrate that the responsible check fails. Exercise an interrupted or inconsistent migration. An ordinary request process cannot apply schema changes.
- Pause Valkey, then recover it. Check bounded fallback, a delayed fill and an authoritative read. The stateless command still works without the stores. A cache outage cannot change a committed decision.
- Exercise the surviving tagged data suite and a relevant image probe. Remove one required assertion in a disposable control and confirm the run cannot report complete coverage.
