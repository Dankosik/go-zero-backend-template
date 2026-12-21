# Data acceptance

Use the [development tools](../dev/README.md) and a trusted local Docker daemon. Run `just test-integration` for all integration tests. To focus on the [data suite](adoption/data_test.go) and [independent adoption](adoption/invitations_adoption_test.go), run from the repository root.

```sh
export PATH="$PWD/.tools/bin:$PATH" GOENV=off GOWORK=off GOFLAGS='' GOTOOLCHAIN=local
go test -count=1 -tags=integration -timeout 30m -v ./tests/adoption
```

## Services and dependencies

[TestPostgresDNS](adoption/postgres_dns_test.go) maps two names to one isolated address and mounts a separate credential directory for each login. The [connection test](integration/testdata/probe/postgres_dns_test.go) checks the selected identity over TLS, wrong SAN, wrong CA, rejected password, role mismatch and ambient configuration. Replace trust and passwords, restart PostgreSQL and exercise each login again.

The [fixture](adoption/fixture_test.go) compiles [Notes](../examples/notes/) with disposable access controls. Product code supplies its own authorization. Store credentials and probes stay outside the copied source.

| Runtime | Exercise |
| --- | --- |
| Notes with PostgreSQL | Read and rename without any cache settings or cache credential. |
| Notes with Valkey | Select the immutable public source in a separate network with no PostgreSQL server or SQL credentials. Require a real cache fill and hit over TLS. The edit route is absent. |
| Notes with both stores | Run two processes, exercise authoritative and display paths, then stop both stores. |
| Standalone | Serve the double operation and drain without either store. |

Use [the denial check](integration/testdata/probe/edits_test.go) to verify refusal without the fixture grant. The permission file belongs to this isolated test only.

## Durable Invitations

Run `go test -count=1 -tags=integration -timeout 15m -v -run '^TestInvitations$' ./tests/adoption` with the environment above. Run the entire case so setup, grant approval, writes and recovery share one disposable database. Use [the copy guide](../docs/development/README.md) to repeat the product edit.

1. The [build](adoption/invitations_adoption_test.go) selects the [command](../examples/invitations/cmd/api/), changes the module and edits the address rule. It regenerates HTTP bindings, tests the selected source with workspace discovery disabled and builds the HTTPS API and its migrator separately. The test issuer and fault controls stay outside the product. Goose belongs only in the migrator. Neither base executable needs River or a broker.
2. The [schema check](adoption/invitations_schema_test.go) refuses an excessive migrator and denies the application before approval. It applies the migration executable and repeats it with no pending SQL. Withhold a column grant, add broader access, change a type or key, or impose a global unique key. Require rejection and a successful release after each repair. Only after approval does the operator grant CONNECT. Exercise [direct application permissions](integration/testdata/probe/invitations_schema_test.go).
3. The [process check](adoption/invitations_test.go) refuses missing settings, wrong trust, an absent database or table, an incompatible type, insufficient access and a late bind failure. A [real request](integration/testdata/probe/invitations_test.go) creates one invitation under the verified actor. Compare the ID and Location to an independent SQL observation. Repeat GET after replacing the API and after restarting PostgreSQL on the same volume. An inaccessible ID stays hidden. Invalid input and denial leave the row count unchanged.
4. Revoke INSERT on `created_by` and `id` and SELECT on `email` separately. Observe live 200, ready 503, refusal of the affected operation and recovery with a new write. Stop and restore PostgreSQL. Verify the same API instance recovers. The [fault probes](integration/testdata/probe/invitations_faults_test.go) distinguish a connection being established from a busy lease, cancel SQL before commit, hold work through TERM, withhold a read or a commit reply, and enable OTLP/HTTP telemetry against a local TCP blackhole to confirm active blocked export leaves a protected POST, retry, single persisted decision, redacted logs and bounded TERM shutdown unaffected. The read deadline returns 504. Check [phase, outcome, cause and pool state](adoption/invitations_faults_test.go), including SQLSTATE `42501` after a grant change and failed cleanup after cancellation.
5. After a lost commit reply confirm `500 outcome_unknown` without a provisional ID. Inspect the new invitation and receipt independently. Recover the 201 and Location on a replacement API. Hide that invitation, expect GET 404 and POST 403 for equal and different addresses. Restore visibility, expect 422 for a different address and recover the same decision for the original address. Check the counts again.

The [application checks](../examples/invitations/integration/postgres_test.go) run against the application with one slot. Observe 504 and zero new rows when the work deadline expires during acquisition or after INSERT. Compare the actual INSERT, COMMIT and SELECT deadlines, and verify separate phase durations in logs and metrics for slow `write`, slow `acquire`, slow `commit`, cancellation during write or rollback, and `ErrCommitUnknown` precedence. Check the transaction limits during a write, then the original settings on the same backend after commit. A read-only session must fail readiness. The [bind failure check](../examples/invitations/integration/lifecycle_test.go) observes the PostgreSQL session before bind and its disappearance while the caller remains alive. The release also rejects removed or weakened constraints. The HTTPS control accepts exactly 512 bytes and rejects 513.

Run `go test -count=1 -tags=integration -timeout 15m -v -run '^TestInvitationObligations$' ./tests/adoption` for the [two optional product copies](adoption/invitations_delivery_test.go). Each selects one producer with its own migration and a worker login. Keep the worker and broker offline during acceptance and replay. Refuse startup without sequence access. Revoke an insert grant while running, expect readiness to fail and observe no invitation, receipt, job or binding after the rejected POST. Restore access, lose the commit reply and compare one matching pending job before and after authorized recovery. For Jobs, start the copied [worker command](../examples/invitations/jobs/cmd/worker/), verify preparation and job completion, then stop it and check that its sessions closed. Exercise [publication and Audit](../examples/invitations/events/README.md) separately. Each migrator must reject a false base or extension postcondition even on a second run.

Run `go test -count=1 -tags=integration -timeout 15m -v -run '^TestInvitationsRollout$' ./tests/adoption` for the [two-binary rollout check](adoption/invitations_rollout_test.go). It builds distinct `v1` and `v2` HTTPS executables against one PostgreSQL instance (`MaxConns: 2` each), rejects expired TLS certificates, wrong identity CA and wrong PostgreSQL CA on `v2` with zero leaked sessions while `v1` serves `A`, verifies fresh credentials and pool totals during overlap, holds `B` at `COMMIT` during `v1` `SIGTERM` drain while `v2` serves `A`, recovers `B` on `v2` after commit-reply loss with `op_ref` and `op_outcome` verified in the same log event, exercises pre-commit failure on `v1` followed by single creation of `C` and policy-expanded `D` (`guest+rollout@example.test`) on `v2`, revokes access to reads and replays, separates compatible rollback (`A`, `B`, `C` on `v1`) from policy-incompatible rollback (`v1` returns 403 for `D` until a compatible `v2` replays `D` without a second write or manual receipt edit), and checks fail-closed forward repair on a synthetic `response_version=2` receipt separately.

The independent build uses disposable dependencies. [Backend handoff](../docs/operations/release.md) still requires verification of the target provider, failover, real ingress draining and live monitoring stack navigation.

## From provisioning to HTTP

1. Keep the application, operator, migration job and test probes separate.
2. Start a fresh PostgreSQL 18.7 server on isolated loopback. Provision independent logins for two databases. The only TCP rule requires SCRAM over TLS.
3. Check startup without a schema, then reject an overprivileged migrator. Verify neither created objects. Apply the first SQL and repeat with zero changes. Insert synthetic data as a separate step. Read two logins and the catalog to confirm operator and object ownership. Reject DDL, TEMP, access to the version ledger, future tables, routines, sequences and the neighboring database with SQLSTATE 42501. Check MAINTAIN explicitly.
4. Force a new physical session for each changed login setting. Reject a wrong authority and an incorrect IP SAN with distinct TLS failures. Observe the rejected migrator through pg_stat_activity while the process remains alive.
5. The public test operation `POST /v1/notes/get` accepts strict JSON such as `{"id":1}`. The isolated service chooses space 1. Check the returned title and revision. Revoke SELECT on space_id used only in the predicate. Require readiness to change from 200 to 503 and back to 200 without restarting, with liveness available. Hold a real table lock, observe the blocked backend, require a bounded refusal and a successful next read.

## Atomic edits

The local write budget reflects a storage trial. With concurrent build activity, one API commit outlasted the original 450 ms operation deadline. An independent observer found exactly one receipt. On a disposable PostgreSQL 18.7 volume with fsync and synchronous_commit on, 256 serial transactions inserting and updating a row over a local socket had a median of 39 ms, p95 of 344 ms and p99 of 470 ms. Ninety-one exceeded 75 ms, a wait that could cut off a duplicate while its winner was committing. These observations informed the [write-only settings](../internal/platform/postgres/README.md#further-boundaries). They do not measure deployment capacity. The single-slot test checks that these settings never leak into a later read.

The [HTTP contract](../docs/contracts/foundation.md#disposable-data-api) uses a test permission file mounted read-only. Change it between requests and require a replay denial before decoding. The two processes use separate pools. A blocking transaction releases its row only after the server observes both waiting backends through pg_blocking_pids. A separate observer checks committed state. Compare the winner with its actual input independent of scheduling. Check replies and stored fields for a repeated edit, conflicting input, two writers on one revision, a canceled request and a replay after another change. The fixture installs version 1 first, repeats the job and then grants the new privileges in version 2.

The [fault probe](integration/testdata/probe/disconnect_test.go) forwards opaque TLS bytes inside the isolated namespace. A deferred trigger provides a barrier during COMMIT. In one case observe a durable receipt and withhold the server reply until the database operation times out. The HTTP client must receive `outcome_unknown` even when the driver reports a deadline error. A fresh process resolves the same command. In the other case cut the response path before the transaction completes. Observe an absent receipt on the primary and a second attempt waiting on the original key before releasing the barrier. A failed COMMIT never supplies a provisional revision.

The [stock exercise](integration/testdata/probe/stock_test.go) checks last-unit commit and rollback, opposite input orders, foreign keys, missing and repeated items, integer overflow and concurrent release. Its schema is disposable.

The [single-slot exercise](../examples/notes/integration/testdata/notes/rename_test.go) calls Notes directly against PostgreSQL. Observe the actual driver calls and backend IDs during cancellation, panic, a failed last statement, CAS loss, server rejection at commit and a damaged connection. Require a live bounded rollback context, the original committed data on a separate connection and a successful next call. A replay issues no new UPDATE or COMMIT. The injected SQLSTATE tests exercise classification. The socket tests independently exercise actual reply loss.

To disable the new write path stop admitting edits and retain both tables. Preserve authorization and a protected reconciliation route for outstanding operation keys. The previous reader can use the expanded schema. Keep the original application grants and journal until the owner closes the recovery window.

## Schema upgrade rehearsal

The [upgrade check](adoption/upgrade_test.go) builds two revisions of the same disposable service. Start the predecessor with versions 1 and 2, commit writes and keep a prepared projection alive. [Version 3](../examples/notes/migrations/00003_subtitle.sql) adds a nullable subtitle. The check installs the [new projection](../examples/notes/integration/upgrade/projection.go.txt) as a complete Go file before building the successor executable. The new reader returns the subtitle and checks permission at startup and on readiness. Compare all original fields, keys and receipts before and after the migration, exercise both binaries on shared rows, check a non-null value survives old writes and start the old executable again. Repeat with the actual preceding service release before authorizing a rollback.

Check the [migration inputs](../docs/operations/release.md#postgresql-artifacts) against the release. Reject altered executable, SQL, query or manifest, an inconsistent journal or a changed applied prefix.

The [adjacent reader check](integration/testdata/probe/upgrade_test.go) reads a non-null subtitle through the upgraded primary endpoint. For that same row the public display must return only the title and revision on both a cold read and a cache hit. Block the source table for the second request to rule out a fresh SQL read.

Seed a real rename and its receipt before the expansion. On a disposable copy require startup refusal with a missing subtitle and then a bigint in its place. The old binary must continue to serve the original database. Observe a lock timeout and a terminated DDL session separately. Check rollback of the earlier function creation, the original keys and rows, the admitted SQL hash and manifest, and the previous Goose prefix. Two concurrent migrators must both reach the database before the test releases the advisory lock. Follow the same backend PID holding the lock across admission, expansion and final verification. Expect one applied version and a zero-change verification. Repeat the failure controls for a completed concurrent index without a journal entry, an invalid unique index, changed bytes, inconsistent history and a missing grant.

Returning to the predecessor is safe only while it can preserve later values and honor retained receipts. Dropping `title` or changing the meaning of `(space_id, actor, op)` would break that promise. Pause affected writes, preserve authorized reconciliation, restore compatibility through a forward migration and reconcile outstanding work before resuming. Follow the [repair procedure](../docs/operations/release.md#rollback-and-repair).

## Optional display

The [cache matrix](adoption/cache_test.go) uses the same service inputs with the display extension enabled. Both processes keep their authoritative read and write paths. Exercise TLS name and CA refusals, password denial, the exact Valkey ACL and no unexpected ACL log entries on the positive path. Count actual SELECT calls with pg_stat_statements. A valid hit must succeed even while the database table is blocked. Distinguish a miss, empty data, invalid fields, wrong scope, expired or future samples and an outage.

The permission probe alone can write the synthetic grant file. Wait for 100 Continue to prove admission to body decoding, revoke access and require 403. The application always sees a read-only mount. A slow authorization check must finish before the final age decision.

Coordinate the old SELECT, a committed edit, DEL and a late SET. Observe the released lease before SET and the original timestamp after it. Hold a GET response across its deadline, cancel a caller and exhaust both single-slot pools. Reject a slow source result. Deny SET and DEL independently of the database outcome. Extend a stale key's TTL and require the newer source value once its sample expires.

Pause and stop Valkey. Use fixed arrival times across both processes, both repeated and distinct keys, and an independent active write and readiness request. Observe four blocked reads, fast refusal and the recovered replicas filling and hitting the cache. Read the sent, served, refused, SQL, p95 and p99 observations together. This local workload tests admission and failure recovery. It establishes no fleet quota, production SLO or Redis compatibility.

## Process failures

The [lifecycle exercise](adoption/process_test.go) runs the Notes binary in a Linux container. Compare the container IDs, start times, PIDs and restart counts while stopping and restoring Valkey and PostgreSQL. With PostgreSQL offline require live 200, ready 503 and a refused authoritative read. After recovery read through both processes and verify a new write from the other process. Allow a disposable PostgreSQL instance up to 45 seconds for its own shutdown checkpoint and require exit zero without an OOM kill. Keep the eight-second service deadline separate.

Rotate the application and migration passwords, display ACL, server certificates and CA on disposable stores. Observe an authenticated session across a password change, then require fresh connections. Check the old password against the new trust root and the old root with the new credentials independently. An outdated application must remain live without silently adopting new trust. A wrong cache credential alone still permits authorized reads and readiness. Replace the process under controlled conditions. Check the real migration job reports zero changes and the new application can populate the cache.

For signal timing the [Linux controller](integration/testdata/probe/process_test.go) and one app share the private PID namespace of the long-lived network owner. Only the exact application command can receive a signal. Both processes run under UID 65532 without capabilities.

The [client close check](../examples/notes/integration/testdata/notes/servicecontext_test.go) keeps its process alive. Start with a database login in the cache settings. Require cache setup to fail and check PostgreSQL for leaked application sessions after a valid setup. Prime a real cache connection, reserve a database lease and confirm there is spare capacity. While Close waits for the lease, the cache must already reject work and the database must stop new acquisition. Verify that the outstanding query can still finish. Return the lease and require the pool to close. Removing either client close must fail this check even if every shutdown event is still printed.

1. Establish successful SET and DEL controls and capture Valkey command counters. Hold a real table lock. Observe the waiting write and display read on PostgreSQL. Send TERM and require a refused new request and readiness 503 while liveness is 200. Verify both operations are still blocked before releasing them.
2. Compare the completed read, committed value and single receipt. Require both optional writes to be skipped, unchanged SET and DEL counters, the last HTTP user before client close events, then cache, pool and logger in order. Require exit 0 without an OOM kill and no application sessions.
3. Hold the conditional update of another command, drain admission and force SIGKILL. Require a lost response, exit 137 without OOM, no false clean shutdown, no surviving session and no partial effect. Retry the original keys after restart and check one stored result for each intent. This tests a forced interruption. It makes no promise that an arbitrary hung socket can close gracefully.

Only the local go-zero development mode is supported. Exercise marked headers, a 404 path, rejected bodies, a driver error, bad cache data, cache failures, canceled requests and full admission. Send a fixed public error to the server log and pass the marker in the database error detail. An independent application login verifies the driver received it. Inspect HTTP bodies, headers, trailers, stdout and stderr. No telemetry exporter or other operating mode is enabled. Requalify all output channels when adding one.

The [response controls](adoption/response_test.go) supply a marked 503 followed by a valid 200. The first reply must stop the check. Preserve the observed HTTP status on disclosure or oversize, inspect trailers, and refuse redirects. An unsafe response cannot count as a lost connection during forced exit. Inspect both streams of each store and service before removing its container.

## Recovery and evidence

Use the [PostgreSQL procedure](../internal/platform/postgres/README.md) to investigate target refusals. Preserve the last compatible application and data history. Recreate only the disposable test cluster. The [network owner](adoption/cluster_test.go) outlives the stores. For interrupted runs verify the namespace and test mounts first. See [container recovery](../deploy/README.md#recovery).

Local Docker results cover the tested architecture and inputs. Verify hosted status, release artifacts, production access policy, recovery objectives and workload capacity separately.
