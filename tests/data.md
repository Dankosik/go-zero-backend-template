# Data acceptance

Needs [dev tools](../dev/README.md) and local Docker. Run `just test-integration` for all suites, or focus on [data](adoption/data_test.go) and [adoption](adoption/invitations_adoption_test.go) from repo root:

```sh
export PATH="$PWD/.tools/bin:$PATH" GOENV=off GOWORK=off GOFLAGS='' GOTOOLCHAIN=local
go test -count=1 -tags=integration -timeout 30m -v ./tests/adoption
```

## Services and dependencies

[Notes fixture](adoption/fixture_test.go) builds [Notes](../examples/notes/) with disposable read-only grants outside copied source ([denial probe](integration/testdata/probe/edits_test.go) verifies refusal without the grant):

| Runtime | Exercise |
| --- | --- |
| Notes + PostgreSQL | Read/rename without cache config or credentials. |
| Notes + Valkey | Immutable public source on isolated network, no PG/SQL creds; TLS fill + hit; edit route absent. |
| Notes + both stores | Two processes exercise authoritative + display paths, then stop both stores. |
| Standalone | Serves `POST /v1/double` and drains without stores. |

| Test / File | Scope & key mechanics |
| --- | --- |
| [`TestPostgresDNS`](adoption/postgres_dns_test.go), [DNS probe](integration/testdata/probe/postgres_dns_test.go) | Maps 2 DNS names -> 1 isolated address with separate cred dirs; checks TLS identity, wrong SAN/CA, bad password, role mismatch, ambient config; rotates trust/passwords, restarts PG, re-tests logins. |
| Provisioning -> HTTP | Isolated PG **18.7** (SCRAM/TLS, 2 DBs, separate app/operator/migrator/probes). Refuses missing schema and overprivileged migrator (0 objects); runs SQL + 0-change repeat; verifies ownership; rejects DDL, `TEMP`, ledger, future objects, `MAINTAIN`, neighboring DB (`SQLSTATE 42501`). New session per changed setting; distinct CA vs IP-SAN errors; `pg_stat_activity` checks live rejected migrator. `POST /v1/notes/get` (`{"id":1}`, space 1): revoking `SELECT` on predicate-only `space_id` flips ready `200 -> 503 -> 200` (`live 200`, no restart); table lock proves bounded refusal + recovery read. |

## Durable Invitations

Run `TestInvitations` whole (shared disposable DB; see [copy guide](../docs/development/README.md)) using the env above:

```sh
go test -count=1 -tags=integration -timeout 15m -v -run '^TestInvitations$' ./tests/adoption
go test -count=1 -tags=integration -timeout 15m -v -run '^TestInvitationObligations$' ./tests/adoption
go test -count=1 -tags=integration -timeout 15m -v -run '^TestInvitationsRollout$' ./tests/adoption
```

| Test / File | Scope & key mechanics |
| --- | --- |
| [Build](adoption/invitations_adoption_test.go) | Copies [`invitations/cmd/api`](../examples/invitations/cmd/api/), rewrites module/address rule, regenerates bindings, tests with workspace off, builds HTTPS API and Goose migrator separately (issuer/faults outside product; Goose in migrator only; no River/broker). |
| [Schema](adoption/invitations_schema_test.go), [probe](integration/testdata/probe/invitations_schema_test.go) | Refuses overprivileged migrator and pre-approval app; migrator + 0-change repeat; rejects missing/extra grants, altered type/key or global unique until repaired; grants `CONNECT` post-approval only. |
| [Process](adoption/invitations_test.go), [probe](integration/testdata/probe/invitations_test.go) | Refuses bad config/trust/DB/table/type, low grants, late bind failure; verifies ID/`Location` via independent SQL; repeats `GET` across API replacement and PG volume restart; hides inaccessible ID; invalid/denied calls leave row count unchanged. |
| [Faults](adoption/invitations_faults_test.go), [probes](integration/testdata/probe/invitations_faults_test.go) | Revokes `INSERT` (`created_by`, `id`) and `SELECT` (`email`) (`live 200`, `ready 503`, recovery); PG restart recovers same API; distinguishes dial vs busy lease, pre-commit cancel, `TERM` hold, read timeout (`504`), lost commit (`500 outcome_unknown`, no provisional ID -> `201`+`Location` on replacement; hide -> `GET 404`/`POST 403`; restore -> `422` mismatch/`201` match); checks `SQLSTATE 42501` and cleanup failure. OTLP/HTTP against local TCP blackhole leaves POST, retry, single receipt, redaction and `TERM` drain intact. |
| [Single-slot](../examples/invitations/integration/postgres_test.go), [lifecycle](../examples/invitations/integration/lifecycle_test.go) | 1-slot pool: `504`/0 rows on acquire or post-`INSERT` deadline, actual `INSERT`/`COMMIT`/`SELECT` deadlines, phase metrics/logs (`write`/`acquire`/`commit`/cancel/`ErrCommitUnknown`), post-commit limit reset, read-only readiness fail. Bind fail observes PG session open then close while caller lives; rejects weakened constraints; HTTPS accepts **512 B**, rejects **513 B**. |
| [`TestInvitationObligations`](adoption/invitations_delivery_test.go) | Optional Jobs + Events copies (own migration/worker login); worker/broker offline during accept/replay; refuses startup without sequence grant; revoking insert fails readiness with 0 rows/jobs; lost commit leaves 1 pending job pre/post recovery. Jobs [worker](../examples/invitations/jobs/cmd/worker/) finishes + closes sessions; [Events/Audit](../examples/invitations/events/README.md) separate; migrators reject false base/extension postconditions on repeat. |
| [`TestInvitationsRollout`](adoption/invitations_rollout_test.go) | `v1`/`v2` HTTPS on one PG (`MaxConns: 2` each): `v2` rejects expired cert and wrong identity/PG CA with 0 leaked sessions while `v1` serves `A`; checks overlap pool totals; holds `B` at `COMMIT` during `v1` `SIGTERM` while `v2` serves `A`; recovers `B` on `v2` (`op_ref`+`op_outcome` in same log); pre-commit fail on `v1`, creates `C` + policy-expanded `D` (`guest+rollout@example.test`) on `v2`; revokes access; separates compatible rollback (`A`/`B`/`C` on `v1`) from policy-incompatible rollback (`v1` returns `403` for `D` until `v2` replays `D` with 0 extra writes/receipt edits); fail-closed forward repair on `response_version=2`. |

Target provider, failover, ingress drain and live monitoring belong to [backend handoff](../docs/operations/release.md).

## Atomic edits

**Storage trial:** Under concurrent builds one commit outlasted the original **450 ms** deadline (1 receipt observed). On disposable PG **18.7** (`fsync` + `synchronous_commit` on), **256** serial insert+update txs over a local socket measured **median 39 ms**, **p95 344 ms**, **p99 470 ms**, **91 > 75 ms** (could cut off a duplicate during winner commit). Informed [write-only settings](../internal/platform/postgres/README.md#further-boundaries) (not capacity); single-slot test proves write settings never leak to reads.

| Test / File | Scope & key mechanics |
| --- | --- |
| [Disposable data API](../docs/contracts/foundation.md#disposable-data-api) | Two procs, separate pools, read-only grant file (mid-run revoke denies replay pre-decode). Blocking tx releases after `pg_blocking_pids` confirms both waiters; independent observer checks repeat, conflict, 2 writers on 1 revision, cancel, post-change replay. Installs v1, repeats job, grants v2. |
| [Disconnect probe](integration/testdata/probe/disconnect_test.go) | Opaque TLS proxy + deferred-trigger `COMMIT` barrier. (1) Durable receipt + withheld reply past DB deadline -> HTTP `outcome_unknown` even on driver deadline error; fresh proc resolves key. (2) Cut reply pre-commit -> absent receipt, 2nd attempt waits pre-release; failed `COMMIT` returns no provisional revision. |
| [Inventory](../examples/inventory/README.md) ([int](../examples/inventory/integration/reservation_test.go), [adopt](adoption/inventory_adoption_test.go)), [stock probe](integration/testdata/probe/stock_test.go) | Inventory owns single-SKU reserve/confirm/release/commit-loss/grants. Multi-SKU probe tests opposite lock orders (`ORDER BY sku FOR NO KEY UPDATE`), FKs, missing/duplicate items, integer overflow, concurrent multi-SKU release. |
| [Single-slot Notes](../examples/notes/integration/testdata/notes/rename_test.go) | Observes driver calls & backend IDs on cancel, panic, failed last stmt, CAS loss, commit reject, damaged conn; checks bounded rollback ctx, intact data on separate conn, next call, 0 new `UPDATE`/`COMMIT` on replay. Injected SQLSTATEs test classification separately from socket loss. |

To disable edits: stop admission and keep both tables, authz, reconciliation route, grants and journal until recovery closes (previous reader works on expanded schema).

## Schema upgrade rehearsal

| Test / File | Scope & key mechanics |
| --- | --- |
| [`upgrade_test.go`](adoption/upgrade_test.go) | Predecessor (`v1`+`v2`, committed writes, prepared projection) -> [v3 nullable `subtitle`](../examples/notes/migrations/00003_subtitle.sql) + [new projection](../examples/notes/integration/upgrade/projection.go.txt) (Go file; startup/readiness grant check). Verifies original fields/keys/receipts, both binaries on shared rows, non-null `subtitle` preserved across old writes, predecessor restart. |
| [Adjacent probe](integration/testdata/probe/upgrade_test.go) | Upgraded primary returns `subtitle`; public display returns only `title`+`revision` on cold read and cache hit (table locked on hit). |
| Failure & lock controls | Seeded rename+receipt pre-expansion; refuses missing `subtitle` or `bigint` substitute while old binary serves original DB. Lock-timeout and killed-DDL cases verify rollback of function creation, keys/rows, SQL hash/manifest, Goose prefix. Two concurrent migrators reach DB pre-advisory-lock release (same backend PID across admission/expansion/verify -> 1 version + 0-change repeat). Rejects unjournaled concurrent index, invalid unique index, altered bytes, bad history, missing grant. |

Verify inputs via [PostgreSQL artifacts](../docs/operations/release.md#postgresql-artifacts) and follow [rollback and repair](../docs/operations/release.md#rollback-and-repair) (safe only while predecessor preserves later values/receipts—dropping `title` or changing `(space_id, actor, op)` breaks it; rehearse with actual predecessor).

## Optional display

| Test / File | Scope & key mechanics |
| --- | --- |
| [Cache matrix](adoption/cache_test.go) | `TestNoCache` pre-Valkey (`/v1/notes/display` in `cache_bypass`, `Cache-Control: no-store`); authoritative paths on both procs. IP/DNS TLS (`valkey.test`/`other.test`), CA/password refusal, exact Valkey ACL (0 unexpected logs), `pg_stat_statements` `SELECT` count, hit under table lock; covers miss, empty, bad fields, wrong key/scope, expired/future samples, outage. |
| [HTTP probe](integration/testdata/probe/cache_test.go), [`TestPreview/oversized_repair`](../examples/notes/integration/testdata/notes/display_test.go) | **4097 B** breaches **4096 B** cap (2nd proc reads repaired value without SQL). **8192 B** overflows client buffer—with **`go-redis 9.24.1`**, next `SET` may open new TLS conn, so `oversized_repair` gives repair `SET` the **120 ms** cold-GET budget (1 SQL read, bounded TTL, warm hit); service keeps **30 ms** best-effort update budget. |
| Authz, race & pool isolation | Only probe writes grant file (app read-only); waits for `100 Continue`, revokes -> `403`. Mid-read revoke skips Valkey fill; revoke at `SET` returns `ErrPermission` with no data (unchanged grant returns display); slow authz finishes pre-age check. Coordinates old `SELECT`, edit, `DEL`, late `SET` (released lease pre-`SET`, original timestamp + bounded `PTTL`, stale-revision `Rename` -> `ErrConflict`, TTL extend forces newer source once `sampled_before_ms` expires). Tests held `GET` deadline, cancel, `NewPreview(notes, nil, false)`, shared `MaxConns: 2` under outage/cache-less (2nd display fails pre-checkout while `Rename` + `/readyz` SQL use reserved slot), single-slot exhaustion, slow source reject, `SET`/`DEL` denial independent of DB. |
| Outage burst | Pauses/stops Valkey under fixed arrivals across both procs (repeated/distinct keys + write + readiness): 4 blocked reads, fast refusal, recovery fill/hit under table lock; logs sent/served/refused/SQL/p95/p99 (no fleet quota, SLO or Redis compatibility). |

## Process failures

| Test / File | Scope & key mechanics |
| --- | --- |
| [Lifecycle](adoption/process_test.go) | Linux container checks IDs, start times, PIDs, restarts across Valkey/PG stop+restore (PG offline: `live 200`, `ready 503`, read refused; recovers across both procs with cross-proc write). Disposable PG gets **45 s** shutdown checkpoint (exit `0`, no OOM), separate from **8 s** service deadline. |
| Rotation & [TLS fixture](fixtures/probe/stores.go) | Rotates app/migrator passwords, display ACL, certs, CA. Writes new filenames and switches relative symlink inside mounted dir (prevents Docker bind-mount stale length truncating longer certs). Checks existing session across password change, fresh conns, old password+new CA and old CA+new creds; outdated app stays live without new trust; bad cache creds keep reads/readiness; replacement runs 0-change migration + fills cache. |
| [Signal controller](integration/testdata/probe/process_test.go), [client close](../examples/notes/integration/testdata/notes/servicecontext_test.go) | Controller + app share private PID namespace of [network owner](adoption/cluster_test.go) as Linux UID **65532**, no caps (signals restricted to exact app cmd). Close test keeps proc alive: DB login in cache config fails with 0 leaked sessions; while `Close` waits on active DB lease (spare capacity verified), cache rejects work and DB blocks new leases while in-flight query finishes, then pool closes (removing either close fails even if logs print). |
| [Response controls](adoption/response_test.go) & redaction | Local go-zero dev mode only (no telemetry exporter; requalify channels when adding one). Secret markers in headers, 404 path, rejected bodies, DB error detail (verified by separate login), bad cache/failures, cancels, full admission; scans bodies/headers/trailers + container stdout/stderr pre-removal. Marked `503` before `200` halts check; preserves status on disclosure/oversize, checks trailers, refuses redirects, never treats unsafe reply as lost conn on forced exit. |

**Shutdown & forced-kill sequence:** (1) Capture `SET`/`DEL` controls and Valkey counters, hold table lock with waiting write + display read, send `SIGTERM` -> refuse new requests, `ready 503`, `live 200`, both still blocked pre-release. (2) Verify completed read, committed value, single receipt, optional cache writes skipped (unchanged counters), log order (`last HTTP user -> cache -> pool -> logger`), exit **0** (no OOM), 0 app sessions. (3) Hold conditional update, drain admission, send `SIGKILL` -> lost reply, exit **137** (no OOM), no false clean shutdown, 0 sessions, no partial effect; retry after restart confirms 1 result per intent (forced interruption, not hung-socket drain promise).

See [PostgreSQL runbook](../internal/platform/postgres/README.md), [container recovery](../deploy/README.md#recovery) ([network owner](adoption/cluster_test.go) outlives stores—check namespace/mounts before recreating disposable cluster) and [test boundaries](README.md#test-ownership).
