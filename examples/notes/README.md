# Notes

[`Rename`](internal/notes/rename.go) commits an edit receipt and conditional update in one PostgreSQL transaction: first edit matching expected revision wins, conflicts return `409`, and retrying a lost reply with the **same operation UUID and unchanged body** returns the winning revision even after a later edit (lost reply never proves rollback).

## What to take and runtime rules

* **Copy:** [`internal/notes`](internal/notes), [`cmd/notes`](cmd/notes), [`etc/notes.yaml`](etc/notes.yaml), [`cmd/migrate`](cmd/migrate), [`migrations`](migrations), [`verify.sql`](verify.sql), and imported platform packages ([PostgreSQL](../../internal/platform/postgres/README.md) owns connections, budgets, commit classification; service owns access, scope, revisions, replay, HTTP outcomes). Keep [`integration`](integration) (file-based permission switch, alternate projection) in test harness ([shared rules](../README.md#shared-rules-for-all-examples)).
* **Routes & identity:** loopback `POST /v1/notes/{rename,get,display}` (`get` is authoritative). `-space` and `-actor` are process flags (missing either denies access); multi-user products derive both from auth and recheck on reads, edits, and replay ([Invitations](../invitations)).
* **Display cache ([`display.go`](internal/notes/display.go), [`redis/display`](../../internal/platform/redis/display/README.md)):** omit `Cache`/`TrustedClock` for PG-only `cache_bypass` (same admission limits + monotonic age; `TrustedClock: true` without `Cache` rejected). With `Cache`: namespace `local:notes:display:v2:...`, `2s` staleness, `Cache-Control: no-store`, access checks before lookup, after `GET`, after primary read before `SET`, and after `SET` before age check. Pool slot cap: `min(2, MaxConns/2)` (`MaxConns >= 2`, reserving headroom for writes and `/readyz`), else `1` unisolated slot (`MaxConns == 1`). Enable `TrustedClock` only within `25 ms` error. Cache-only exercise uses an immutable local record.

## Run locally

Provision `notes` via [`deploy/postgres.sql`](../../deploy/postgres.sql), configure `etc/notes.yaml` (app login + optional Valkey files), and run from `examples/notes`:

```sh
go run ./cmd/migrate
# After verification: grant app CONNECT and seed note 1 (rev 1) as operator.
go run ./cmd/notes -f etc/notes.yaml -space 1 -actor 7
```

Sample `POST /v1/notes/rename`: `{"id":1,"expected":1,"op":"0c836250-c340-4b2a-9e48-ffde4cac1191","title":"Draft"}`.

## Verify

```sh
go test -race -count=1 ./internal/platform/redis/... ./examples/notes/...
go test -race -count=1 -tags=integration -run '^Test(Data|Cache|Policy|PostgresDNS|ResponseGuard)$' ./tests/adoption
```

| Suite | File | Coverage |
| --- | --- | --- |
| Database | [data_test.go](../../tests/adoption/data_test.go) | Concurrent edits, lost commit reply. |
| Upgrades | [upgrade_test.go](../../tests/adoption/upgrade_test.go) | Populated DDL, interrupted release, rollback to old reader, binary-digest manifest. |
| Cache | [cache_test.go](../../tests/adoption/cache_test.go) | Revocation, stale fills, outages, shutdown. |
