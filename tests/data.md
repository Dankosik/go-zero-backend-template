# Data acceptance

Run the [data suite](integration/data_test.go) with the [locked tools](../docs/development/README.md) and a local Docker Engine. No database URL, password or published port is required.

```sh
python3 -IB dev/migrations.py tools
export PATH="$PWD/.tools/bin:$PATH" GOENV=off GOWORK=off GOFLAGS='' GOTOOLCHAIN=local
go test -count=1 -tags=data -timeout 15m -v ./tests/integration
```

The [repository verifier](../dev/verify.py) rejects a skip or missing [named case](../dev/policy/data-tests.txt). The [policy control](integration/policy_test.go) runs a real response test in isolation, removes it and replaces it with a skip. Both negative controls must leave the result unpublished even when another test passes. The outer tests also require successful execution of each selected Linux probe and its required subtests.

## Services and dependencies

[TestPostgresDNS](integration/postgres_dns_test.go) maps two names to one isolated address and mounts a separate credential directory for each login. The [connection test](integration/probe/postgres_dns_test.go) checks the selected identity over TLS, wrong SAN, wrong CA, rejected password, role mismatch and ambient configuration. Replace trust and passwords, restart PostgreSQL and exercise each login again. [Protected Notes](integration/protected_test.go) uses the same server SAN through a Docker DNS alias in a separate network test.

The [fixture](integration/fixture_test.go) builds the explicit [Notes command](adoption/testdata/notes/services/notes/cmd/notes) and the existing [Standalone API](../services/standalone). For image and migration checks it copies the service sources, platform and build inputs into a disposable checkout. Each revision has its own image tag. SQL history belongs to that checkout. No generator or upstream repository history is needed.

| Runtime | Exercise |
| --- | --- |
| Notes with PostgreSQL | Read and rename without any cache settings or cache credential. |
| Notes with Valkey | Select the immutable public source in a separate network with no PostgreSQL server or SQL credentials. Require a real cache fill and hit over TLS. The edit route is absent. |
| Notes with both stores | Run two processes, exercise authoritative and display paths, then stop both stores. |
| Standalone | Serve the double operation and drain with both stores stopped and no data settings. |

The image probe runs with the committed configuration and fresh per-process credentials. The [Notes smoke test](adoption/testdata/notes/services/notes/smoke/notes/smoke_test.go) requires readiness, refusal of a protected read without the fixture grant and drain. The operation tests reuse the inspected image ID and mount a synthetic permission file. The fixture identity is for disposable tests only.

## Durable Invitations

Run `go test -count=1 -tags=data -timeout 15m -v -run '^TestInvitations$' ./tests/integration` with the environment above. Run the entire case so setup, grant approval, writes and recovery share one disposable database. Use [the copy guide](../docs/development/README.md#persist-invitations-in-postgresql) to repeat the product edit.

1. The [build](integration/invitations_product_test.go) selects the [command](adoption/invitations/testdata/cmd/api/), changes the module and rejects plus-addressing. It regenerates HTTP bindings with pinned goctl, tidies and tests the selected source with `GOWORK=off`, then builds a non-root HTTPS image. The test issuer and fault controls stay outside the product. It checks the exported manifest against the image configuration and supplies its digest and independent Git revision to `package-product`. Goose belongs only in the migrator. Neither base executable needs River or a broker.
2. The [schema check](integration/invitations_schema_test.go) refuses an excessive migrator and denies the application before approval. It applies the packaged Linux amd64 executable and repeats it with no pending SQL. Withhold a column grant, add broader access, change a type or key, or impose a global unique key. Require rejection and a successful release after each repair. On the missing INSERT control the same executable in development mode still reports zero changes. Only after approval does the operator grant CONNECT. Exercise [direct application permissions](integration/probe/invitations_schema_test.go).
3. The [process check](integration/invitations_test.go) refuses missing settings, wrong trust, an absent database or table, an incompatible type, insufficient access and a late bind failure. A [real request](integration/probe/invitations_test.go) creates one invitation under the verified actor. Compare the ID and Location to an independent SQL observation. Repeat GET after replacing the API and after restarting PostgreSQL on the same volume. An inaccessible ID stays hidden. Invalid input and denial leave the row count unchanged.
4. Revoke INSERT on `created_by` and `id` and SELECT on `email` separately. Observe live 200, ready 503, refusal of the affected operation and recovery with a new write. Stop and restore PostgreSQL. Verify the same API instance recovers. The [fault probes](integration/probe/invitations_faults_test.go) distinguish a connection being established from a busy lease, cancel SQL before commit, hold work through TERM and withhold a read or a commit reply. The read deadline returns 504. Check [phase, outcome, cause and pool state](integration/invitations_faults_test.go), including SQLSTATE `42501` after a grant change and failed cleanup after cancellation.
5. After a lost commit reply confirm `500 outcome_unknown` without a provisional ID. Inspect the new invitation and receipt independently. Recover the 201 and Location on a replacement API. Hide that invitation, expect GET 404 and POST 403 for equal and different addresses. Restore visibility, expect 422 for a different address and recover the same decision for the original address. Check the counts again.

The [application checks](adoption/invitations/internal/app/postgres_test.go) run against the copied package with one slot. Observe 504 and zero new rows when the work deadline expires during acquisition or after INSERT. Compare the actual INSERT, COMMIT and SELECT deadlines. Check the transaction limits during a write, then the original settings on the same backend after commit. A read-only session must fail readiness. The [bind failure check](adoption/invitations/internal/app/lifecycle_test.go) observes the PostgreSQL session before bind and its disappearance while the caller remains alive. The release also rejects removed or weakened constraints. The HTTPS control accepts exactly 512 bytes and rejects 513.

Run `go test -count=1 -tags=data -timeout 15m -v -run '^TestInvitationObligations$' ./tests/integration` for the [two optional product copies](integration/invitations_delivery_test.go). Each selects one producer with its own migration and a worker login. The worker and broker stay offline. Refuse startup without sequence access. Revoke an insert grant while running, expect readiness to fail and observe no invitation, receipt, job or binding after the rejected POST. Restore access, lose the commit reply and compare one matching pending job before and after authorized recovery. Exercise [dispatch](adoption/invitations/testdata/jobs/README.md) or [publication and Audit](adoption/invitations/testdata/events/README.md) separately to observe the downstream effect.

The local image and migration package are disposable. The [P1.8 handoff](../docs/architecture/adoption/README.md#local-verification) separates this candidate from mixed-version rollout, target provider, failover and exported telemetry. Notes supplies the populated upgrade controls below.

### Independent build observed on 2026-12-21

On macOS arm64 with Go 1.27.5 and Docker 29.8.2, the host compiled the data test with `go test -c -tags=data`. Running that binary from `tests/integration` let the host deny the product's Go, Git and Python processes read access to both template checkouts. Negative reads of both module files failed. The product used `GOWORK=off`, `GOPROXY=off`, cached dependencies and no replacements. The Docker build received the product binary and Dockerfile. PostgreSQL 18.7 used an isolated volume and SCRAM over TLS.

This earlier storage-only rehearsal passed 24 named cases including parents. The API used a single connection and disposable file identity with export disabled. The Linux amd64 migration job ran under emulation. These SHA-256 identities apply only to source `f64b8a3`, independent revision `83a84b409190349b3e0090f40defc4b031abe6bb`. For the Bearer command see the [new candidate](../docs/architecture/adoption/README.md#local-verification).

| Input | SHA-256 |
| --- | --- |
| Linux arm64 API | `229be374e0c41bf002aedaf57c19d190e627ff082b82b4bc63d2d9ae85eb2453` |
| API image manifest | `6082c475988b6ed693285354ef8c30464fa11e1bc961e0cd77de3edc53de1e18` |
| Settings | `60491c4eba5917a810c9141179456ba8a25d6b96a74809de2b25bdf2680f5021` |
| Linux amd64 migrator | `5c8e60dac0b70fb17e6b01f620ae6b300ead4ad8162cccb2203c0ff45565c2db` |
| Migration manifest | `e74c9a4501c499010f1c760037e483d420312846b22625a1279155175c57ec78` |

## From provisioning to HTTP

1. Build the non-root image using the [repository smoke driver](../dev/smoke.sh). Keep the application, operator, migration job and test probes separate.
2. Start a fresh PostgreSQL 18.7 server on isolated loopback. Provision independent logins for two databases. The only TCP rule requires SCRAM over TLS.
3. Check startup without a schema, then reject an overprivileged migrator. Verify neither created objects. Apply the first SQL and repeat with zero changes. Insert synthetic data as a separate step. Read two logins and the catalog to confirm operator and object ownership. Reject DDL, TEMP, access to the version ledger, future tables, routines, sequences and the neighboring database with SQLSTATE 42501. Check MAINTAIN explicitly.
4. Force a new physical session for each changed login setting. Reject a wrong authority and an incorrect IP SAN with distinct TLS failures. Observe the rejected migrator through pg_stat_activity while the process remains alive.
5. The public test operation `POST /v1/notes/get` accepts strict JSON such as `{"id":1}`. The isolated service chooses space 1. Check the returned title and revision. Revoke SELECT on space_id used only in the predicate. Require readiness to change from 200 to 503 and back to 200 without restarting, with liveness available. Hold a real table lock, observe the blocked backend, require a bounded refusal and a successful next read.

## Atomic edits

The local write budget reflects a storage trial. With concurrent build activity, one API commit outlasted the original 450 ms operation deadline. An independent observer found exactly one receipt. On a disposable PostgreSQL 18.7 volume with fsync and synchronous_commit on, 256 serial transactions inserting and updating a row over a local socket had a median of 39 ms, p95 of 344 ms and p99 of 470 ms. Ninety-one exceeded 75 ms, a wait that could cut off a duplicate while its winner was committing. These observations informed the [write-only settings](../internal/platform/postgres/README.md#further-boundaries). They do not measure deployment capacity. The single-slot test checks that these settings never leak into a later read.

The [HTTP contract](../api/foundation.md#disposable-data-api) uses a test permission file mounted read-only. Change it between requests and require a replay denial before decoding. The two processes use separate pools. A blocking transaction releases its row only after the server observes both waiting backends through pg_blocking_pids. A separate observer checks committed state. Compare the winner with its actual input independent of scheduling. Check replies and stored fields for a repeated edit, conflicting input, two writers on one revision, a canceled request and a replay after another change. The fixture installs version 1 first, repeats the job and then grants the new privileges in version 2.

The [fault probe](integration/probe/disconnect_test.go) forwards opaque TLS bytes inside the isolated namespace. A deferred trigger provides a barrier during COMMIT. In one case observe a durable receipt and withhold the server reply until the database operation times out. The HTTP client must receive `outcome_unknown` even when the driver reports a deadline error. A fresh process resolves the same command. In the other case cut the response path before the transaction completes. Observe an absent receipt on the primary and a second attempt waiting on the original key before releasing the barrier. A failed COMMIT never supplies a provisional revision.

The [stock exercise](integration/probe/stock_test.go) checks last-unit commit and rollback, opposite input orders, foreign keys, missing and repeated items, integer overflow and concurrent release. Its schema is disposable.

The [single-slot exercise](adoption/testdata/notes/services/notes/cmd/notes/rename_test.go) calls Notes directly against PostgreSQL. Observe the actual driver calls and backend IDs during cancellation, panic, a failed last statement, CAS loss, server rejection at commit and a damaged connection. Require a live bounded rollback context, the original committed data on a separate connection and a successful next call. A replay issues no new UPDATE or COMMIT. The injected SQLSTATE tests exercise classification. The socket tests independently exercise actual reply loss.

To disable the new write path stop admitting edits and retain both tables. Preserve authorization and a protected reconciliation route for outstanding operation keys. The previous reader can use the expanded schema. Keep the original application grants and journal until the owner closes the recovery window.

## Schema upgrade rehearsal

The [upgrade check](integration/upgrade_test.go) builds two revisions of the same disposable service. Start the predecessor with versions 1 and 2, commit writes and keep a prepared projection alive. [Version 3](adoption/testdata/notes/services/notes/migrations/00003_subtitle.sql) adds a nullable subtitle. The check installs the [new projection](adoption/testdata/notes/upgrade/projection.go.txt) as a complete Go file before building the successor image. The new reader returns the subtitle and checks permission at startup and on readiness. Compare all original fields, keys and receipts before and after the migration, exercise both binaries on shared rows, check a non-null value survives old writes and start the old image again. Repeat with the actual preceding service release before authorizing a rollback.

Use the manifest from the locally saved OCI image and verify its config digest against the image actually launched. The [migration rehearsal](../dev/migrations.py) runs the packaged Linux amd64 migrator and the exact SQL. Tamper with the binary, SQL, verification query, commit, image digest and manifest identity. Remove a file, add an unlisted one, change the applied prefix in Git and corrupt the synthetic journal. Every mismatch must stop handoff.

The [adjacent reader check](integration/probe/upgrade_test.go) reads a non-null subtitle through the upgraded primary endpoint. For that same row the public display must return only the title and revision on both a cold read and a cache hit. Block the source table for the second request to rule out a fresh SQL read.

Seed a real rename and its receipt before the expansion. On a disposable copy require startup refusal with a missing subtitle and then a bigint in its place. The old binary must continue to serve the original database. Observe a lock timeout and a terminated DDL session separately. Check rollback of the earlier function creation, the original keys and rows, the admitted SQL hash and manifest, and the previous Goose prefix. Two concurrent migrators must both reach the database before the test releases the advisory lock. Follow the same backend PID holding the lock across admission, expansion and final verification. Expect one applied version and a zero-change verification. Repeat the failure controls for a completed concurrent index without a journal entry, an invalid unique index, changed bytes, inconsistent history and a missing grant.

Returning to the predecessor is safe only while it can preserve later values and honor retained receipts. Dropping `title` or changing the meaning of `(space_id, actor, op)` would break that promise. Pause affected writes, preserve authorized reconciliation, restore compatibility through a forward migration and reconcile outstanding work before resuming. Follow the [repair procedure](../docs/operations/release.md#rollback-and-repair).

## Optional display

The [cache matrix](integration/cache_test.go) uses the same service inputs with the display extension enabled. Both processes keep their authoritative read and write paths. Exercise TLS name and CA refusals, password denial, the exact Valkey ACL and no unexpected ACL log entries on the positive path. Count actual SELECT calls with pg_stat_statements. A valid hit must succeed even while the database table is blocked. Distinguish a miss, empty data, invalid fields, wrong scope, expired or future samples and an outage.

The permission probe alone can write the synthetic grant file. Wait for 100 Continue to prove admission to body decoding, revoke access and require 403. The application always sees a read-only mount. A slow authorization check must finish before the final age decision.

Coordinate the old SELECT, a committed edit, DEL and a late SET. Observe the released lease before SET and the original timestamp after it. Hold a GET response across its deadline, cancel a caller and exhaust both single-slot pools. Reject a slow source result. Deny SET and DEL independently of the database outcome. Extend a stale key's TTL and require the newer source value once its sample expires.

Pause and stop Valkey. Use fixed arrival times across both processes, both repeated and distinct keys, and an independent active write and readiness request. Observe four blocked reads, fast refusal and the recovered replicas filling and hitting the cache. Read the sent, served, refused, SQL, p95 and p99 observations together. This local workload tests admission and failure recovery. It establishes no fleet quota, production SLO or Redis compatibility.

## Process failures

The [lifecycle exercise](integration/process_test.go) uses the Notes Linux image. Compare the container IDs, start times, PIDs and restart counts while stopping and restoring Valkey and PostgreSQL. With PostgreSQL offline require live 200, ready 503 and a refused authoritative read. After recovery read through both processes and verify a new write from the other process. Allow a disposable PostgreSQL instance up to 45 seconds for its own shutdown checkpoint and require exit zero without an OOM kill. Keep the eight-second service deadline separate.

Rotate the application and migration passwords, display ACL, server certificates and CA on disposable stores. Observe an authenticated session across a password change, then require fresh connections. Check the old password against the new trust root and the old root with the new credentials independently. An outdated application must remain live without silently adopting new trust. A wrong cache credential alone still permits authorized reads and readiness. Replace the process under controlled conditions. Check the real migration job reports zero changes and the new application can populate the cache.

For signal timing the [Linux controller](integration/probe/process_test.go) and one app share the private PID namespace of the long-lived network owner. Only the exact application command can receive a signal. Both processes run under UID 65532 without capabilities. Ordinary image smoke separately checks PID 1, entrypoint, resources and mounts.

The [client close check](adoption/testdata/notes/services/notes/cmd/notes/servicecontext_test.go) keeps its process alive. Start with a database login in the cache settings. Require cache setup to fail and check PostgreSQL for leaked application sessions after a valid setup. Prime a real cache connection, reserve a database lease and confirm there is spare capacity. While Close waits for the lease, the cache must already reject work and the database must stop new acquisition. Verify that the outstanding query can still finish. Return the lease and require the pool to close. Removing either client close must fail this check even if every shutdown event is still printed.

1. Establish successful SET and DEL controls and capture Valkey command counters. Hold a real table lock. Observe the waiting write and display read on PostgreSQL. Send TERM and require a refused new request and readiness 503 while liveness is 200. Verify both operations are still blocked before releasing them.
2. Compare the completed read, committed value and single receipt. Require both optional writes to be skipped, unchanged SET and DEL counters, the last HTTP user before client close events, then cache, pool and logger in order. Require exit 0 without an OOM kill and no application sessions.
3. Hold the conditional update of another command, drain admission and force SIGKILL. Require a lost response, exit 137 without OOM, no false clean shutdown, no surviving session and no partial effect. Retry the original keys after restart and check one stored result for each intent. This tests a forced interruption. It makes no promise that an arbitrary hung socket can close gracefully.

Only the local go-zero development mode is supported. Exercise marked headers, a 404 path, rejected bodies, a driver error, bad cache data, cache failures, canceled requests and full admission. Send a fixed public error to the server log and pass the marker in the database error detail. An independent application login verifies the driver received it. Inspect HTTP bodies, headers, trailers, stdout, stderr and the [evidence inventory](../dev/evidence.py). No telemetry exporter or other operating mode is enabled. Requalify all output channels when adding one.

The [response controls](integration/response_test.go) supply a marked 503 followed by a valid 200. The first reply must stop the check. Preserve the observed HTTP status on disclosure or oversize, inspect trailers, and refuse redirects. An unsafe response cannot count as a lost connection during forced exit. Inspect both streams of each store and service before removing its container.

## Recovery and evidence

After stopping both stores, the [Standalone check](integration/fixture_test.go) runs the real smoke test. It then swaps in the Notes image ID in a disposable copy of the local reference map, leaving the image record intact. The driver must reject the mismatch before starting an isolated group.

Both the stateless and data smoke runs require a local image record, the expected checkout and command tag, the observed ID, a non-root identity, and successful health and drain probes. A marked output fails the check. A failed smoke can still leave a built image. Only retire its tag after matching the checkout and rechecking the ID. If the record is unavailable, preserve the tag until you establish ownership. See [container recovery](../deploy/README.md#recovery) for a delayed Docker response.

Use the [PostgreSQL procedure](../internal/platform/postgres/README.md) to investigate target refusals. A failed gate stops handoff. Preserve the last compatible application and data history. Recreate only the disposable test cluster. The [network owner](integration/cluster_test.go) outlives the stores. Cleanup removes containers by exact ID and checks the local image tag still refers to the built image. For interrupted runs verify the namespace and test mounts first.

Check the tested tree, base, run, attempt and named results in `out/reports`. Local Docker runs test the daemon's architecture. A local pass cannot establish hosted merge-commit status, native release-platform behavior, production access policy, recovery objectives or workload capacity.
