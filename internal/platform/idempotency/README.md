# Request idempotency

[Catalog](../README.md) · [Migration postconditions](../postgres/migrate/README.md) · [Replay reference](../../../examples/invitations/internal/svc/replay.go) · [Cancel race](../../../examples/messaging/orders/internal/repository/cancel.go)

**Promise.** Durable single-writer election and receipt replay in PostgreSQL. Service defines operation name, principal, tenant scope, semantic equality, lifetime, and replayable outcomes (not a generic HTTP cache).

## Protected write flow

`Lookup` and `SaveTx` conflicts both return [the stored receipt](receipt.go) and run the same replay check: **authorize saved-object access before comparing intent** (`403` before `422` — mismatches leak prior decisions; never turn a hidden/missing target into a miss).

1. **Auth & key:** Authorize before reading body; derive tenant/principal from trusted credentials + stable operation name. Parse `idempotency.Key(r.Header)` (single quoted nonzero UUID); validate body and requested resource access.
2. **Primary lookup:** `saved, err := idempotency.Lookup(ctx, pool, scope)` (all 4 scope fields). Check response version and object ID; verify current access, then call `saved.Match(compare)` (gets comparison version + intent; error on unreadable version). Return saved status/fields on match. JSONB preserves semantic values; use bytes for byte-exact contracts.
3. **Elect & commit (`pgx.ErrNoRows` only):** Check capacity and external snapshots before a Read Committed TX (`defer postgres.Rollback(ctx, tx)`). Call `saved, inserted, err := idempotency.SaveTx(ctx, tx, scope, candidate)` (both versions, normalized intent, status, response); stop on error. If `!inserted`, run step 2 without writing/committing; else mutate + enqueue jobs in the same TX and expose results only after `postgres.Commit(ctx, tx)`.
4. **Conflict read:** `SaveTx` reads the winner in a **new statement** under Read Committed (missing read during in-flight commit cannot rule out a winner).

* **HTTP / outcomes:** bad `Key` → `400`; revoked saved-object access (checked pre-compare) → `403` (even on changed input); authorized `ErrMismatch` (empty result) → `422` (omit prior input); positive proof of concurrent same-intent execution → `409` (lock timeout alone insufficient); `ErrUnresolved` / `postgres.ErrCommitUnknown` → unresolved (reconcile with original identity).

## Boundaries, readiness, and schema

* **Business-row election & custom tables:** Elect the winner on the business row first with the same unique scope when decisions depend on DB-assigned values. Custom receipt tables keep their own SQL/readiness (one authoritative receipt per operation).
* **Readiness:** Run `CheckReplay` at startup/readiness under the serving login (checks every selected/filtered column; remote-only ops still need their peer; see [platform_boundary_test.go](../../../tests/messaging/database/platform_boundary_test.go), [cancel_race_test.go](../../../examples/messaging/orders/integration/handler/cancel_race_test.go)).
* **Schema:** Copy [schema.sql](schema.sql) as a Goose Up migration (`current_database()` derives `<owner>_app` + checks `USAGE` on `app`) and assert `to_regclass('app.request_receipt') IS NOT NULL` + status/FK checks in `verify.sql`. [postgres/migrate](../postgres/migrate/README.md) auto-verifies `app.request_receipt` structure, validated narrowable `http_status` check, and `<owner>_app` `SELECT`/`INSERT`-only grants (no runtime update/delete).
* **Ops:** Keep old readers across retry/restore windows, raw keys out of telemetry, and halt retries to reconcile surviving records after history loss. Test permission changes, different principals, concurrent writes, conflicts, lost commit replies, and offline-downstream replay.
