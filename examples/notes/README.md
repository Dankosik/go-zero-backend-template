# Notes

Two editors rename the same note. [Rename](internal/notes/rename.go) commits an edit receipt and a conditional update in one PostgreSQL transaction. The first edit against the expected revision wins. A conflicting request gets HTTP 409. If the reply disappears, retry with the **same operation UUID and unchanged body**. The saved receipt returns the winning revision even after a later edit. A lost commit reply alone cannot prove rollback.

## What to take

* Copy [the service](internal/notes), [API command](cmd/notes), [settings](etc/notes.yaml), [migration command](cmd/migrate), [SQL](migrations) and [postconditions](verify.sql). Include the platform packages these commands import. [PostgreSQL](../../internal/platform/postgres) owns connection checks, time budgets and commit classification. The service owns access, scope, revision checks, replay equality and HTTP outcomes.
* The command listens on loopback. The local editor and space are process settings. With either missing, access is denied. A multi-user product must derive both from the authenticated request and enforce current access before reads, edits and replay. See [Invitations](../invitations) for a protected API.
* Omit `Cache` and `TrustedClock` for PostgreSQL alone: `/v1/notes/display` stays mounted in `cache_bypass` mode with the same admission limits and local monotonic age check (`TrustedClock: true` without `Cache` is rejected). With a cache, [display](internal/notes/display.go) reuses [the platform display cache](../../internal/platform/redis/display/README.md) under the `local:notes:display:v2:...` namespace, tolerates up to two seconds of staleness, sends `Cache-Control: no-store` and checks access before lookup, after `GET`, after a primary read before `SET`, and again after `SET` before the final age check. Display slot sizing is derived in one place from the shared PostgreSQL pool (`min(2, MaxConns/2)` when `MaxConns >= 2`, reserving headroom for writes and `/readyz`; `MaxConns == 1` runs unisolated with one slot). Enable clock trust only within the configured 25 ms error bound. Use `/v1/notes/get` for authoritative reads. The cache-only exercise uses an immutable local record.

## Run locally

Provision the `notes` database and roles with [the PostgreSQL setup](../../deploy/postgres.sql). Set `DATA_ADDRESS`, `DATA_CA_FILE` and `DATA_PASSWORD_FILE` for the migration login. Configure the separate application login and optional Valkey credential file paths in the YAML. Run the migrator from this directory.

```sh
go run ./cmd/migrate
```

Grant the application login database access after verification. Seed a note under an operator login before editing it. Start the loopback server with `go run ./cmd/notes -f etc/notes.yaml -space 1 -actor 7`. For an existing note 1 at revision 1, send this JSON to `POST /v1/notes/rename`.

```json
{"id":1,"expected":1,"op":"0c836250-c340-4b2a-9e48-ffde4cac1191","title":"Draft"}
```

## Verify

From the repository root, run `go test -race -count=1 ./internal/platform/redis/... ./examples/notes/...`. With local Docker, run `go test -race -count=1 -tags=integration -run '^Test(Data|Cache|Policy|PostgresDNS|ResponseGuard)$' ./tests/adoption`.

The [database tests](../../tests/adoption/data_test.go) race edits and lose a commit reply. The [upgrade exercise](../../tests/adoption/upgrade_test.go) checks populated schema changes, interrupted releases and rollback to the previous reader. Its local manifest identifies the prebuilt application by binary digest. The [cache tests](../../tests/adoption/cache_test.go) check revocation, stale fills, outages and process shutdown. Leave [integration](integration), its file-based permission switch and its alternate projection in the test harness.
