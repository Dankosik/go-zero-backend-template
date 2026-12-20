# Data acceptance

Run the following on the committed template revision with the [locked tools](../docs/development/README.md#set-up-the-tools) and a local Docker Engine. No database URL, password or published port is required.

```sh
just tools
go test -count=1 -tags=data -timeout 15m -v ./tests/integration
```

The full template gate requires the [named cases](../dev/policy/data-tests.txt). It rejects a skip or missing case. The [outer test](integration/data_test.go) checks the selected Linux probe actually ran. A probe timeout, unavailable real dependency or missing positive control fails the gate. Use `just verify-change BASE_SHA` to exercise routing and `just pr BASE_SHA` on a clean revision for complete verification. The local image by itself carries no release authority.

## Product matrix

The [product exercises](integration/products_test.go) start outside the source checkout. Each export checks its module, commit, file hashes, selected tools and absent fixtures before adding services. The product installs its own generators. After an edit to business logic and the corresponding HTTP expectation, generate twice and compare every service file, including SQL and service.profile. Compare the command plan, YAML and actual Linux dependency graph. Remove a selected asset or falsify a declaration and require rejection.

| Selection | Exercise |
| --- | --- |
| Minimal | Generate, build and test Solo and exercise the edited HTTP operation and drain without data configuration. |
| PostgreSQL | Migrate and upgrade the real database, read and rename without a cache. |
| Cache | Serve the fixture's immutable public source, populate a real Valkey over TLS and read the display. No PostgreSQL server, write operation or migration tool is installed. |
| Both | Run two processes, exercise authoritative and display paths, stop both stores and run Solo from that same product. |

The [export tests](../dev/generator/project_test.go) force failed module resolution and conflicting destinations and require no partial output. The distribution tools, private test inputs and sample identities stay in the template. The normal cold API and worker adoption check still runs separately.

The generated service also runs vet and the locked linter with its data tests enabled. Each data command goes through the product's own `just smoke` before the fault exercises reuse its inspected image ID. The smoke driver sees the committed configuration and fresh per-process files. It supplies no test identity. The separate operation tests explicitly authorize their temporary service through the fixture mount. A built image without positive smoke results cannot pass.

## From export to HTTP

1. Export `example.org/library` outside the checkout with PostgreSQL. Verify the migration tool and recipe. Remove the tool and require inventory failure. The [single input set](adoption/testdata/notes) never enters a clean distribution. Run `just add-service notes api`, install the contract, generate, copy the editable files and SQL, then generate again. No manual service.profile edit is permitted.
2. Build the actual non-root image with the product's image recipe. Keep the application, operator, migration job and test probes separate. The network owner has networking disabled. Start a fresh PostgreSQL 18.7 server on the shared loopback. Provision independent logins for two databases. The only TCP rule requires SCRAM over TLS.
3. Check startup without a schema, then reject an overprivileged migrator. Verify neither created objects. Apply the first SQL and repeat with zero changes. Insert synthetic data as a separate step. Read two logins and the catalog to confirm operator and object ownership. Reject DDL, TEMP, access to the version ledger, future tables, routines, sequences and the neighboring database with SQLSTATE 42501. Check MAINTAIN explicitly.
4. Force a new physical session for each changed login setting. Reject a wrong authority and an incorrect IP SAN with distinct TLS failures. Observe the rejected migrator through pg_stat_activity while the process remains alive.
5. The public test operation `POST /v1/notes/get` accepts strict JSON such as `{"id":1}`. The isolated service chooses space 1. Check the returned title and revision. Revoke SELECT on space_id used only in the predicate. Require readiness to change from 200 to 503 and back to 200 without restarting, with liveness available. Hold a real table lock, observe the blocked backend, require a bounded refusal and a successful next read.

## Atomic edits

The local write budget reflects a storage trial. With concurrent build activity, one API commit outlasted the original 450 ms operation deadline. An independent observer found exactly one receipt. On a disposable PostgreSQL 18.7 volume with fsync and synchronous_commit on, 256 serial transactions inserting and updating a row over a local socket had a median of 39 ms, p95 of 344 ms and p99 of 470 ms. Ninety-one exceeded 75 ms, a wait that could cut off a duplicate while its winner was committing. These observations informed the [write-only settings](../internal/platform/postgres/README.md#further-boundaries). They do not measure deployment capacity. The single-slot test checks that these settings never leak into a later read.

The [HTTP contract](../api/foundation.md#disposable-data-api) uses a test permission file mounted read-only. Change it between requests and require a replay denial before decoding. The two processes use separate pools. A blocking transaction releases its row only after the server observes both waiting backends through pg_blocking_pids. A separate observer checks committed state. Compare the winner with its actual input independent of scheduling. Check replies and stored fields for a repeated edit, conflicting input, two writers on one revision, a canceled request and a replay after another change. The fixture installs version 1 first, repeats the job and then grants the new privileges in version 2.

The [fault probe](integration/probe/disconnect_test.go) forwards opaque TLS bytes inside the isolated namespace. A deferred trigger provides a barrier during COMMIT. In one case observe a durable receipt and discard the server reply. The HTTP client must receive `outcome_unknown`. A fresh process resolves the same command. In the other case cut the response path before the transaction completes. Observe an absent receipt on the primary and a second attempt waiting on the original key before releasing the barrier. A failed COMMIT never supplies a provisional revision.

The [stock exercise](integration/probe/stock_test.go) checks last-unit commit and rollback, opposite input orders, foreign keys, missing and repeated items, integer overflow and concurrent release. Its schema is disposable. There is no shop dependency in a generated product.

The [single-slot exercise](adoption/testdata/notes/services/notes/internal/repository/rename_test.go) uses the exported repository against PostgreSQL. Observe the actual driver calls and backend IDs during cancellation, panic, a failed last statement, CAS loss, server rejection at commit and a damaged connection. Require a live bounded rollback context, the original committed data on a separate connection and a successful next call. A replay issues no new UPDATE or COMMIT. The injected SQLSTATE tests exercise classification. The socket tests independently exercise actual reply loss.

To disable the new write path stop admitting edits and retain both tables. Preserve authorization and a protected reconciliation route for outstanding operation keys. The previous reader can use the expanded schema. Keep the original application grants and journal until the owner closes the recovery window.

## Schema upgrade rehearsal

The [upgrade check](integration/upgrade_test.go) builds two revisions of the same disposable service. There is no previously published Notes release. Start the predecessor with versions 1 and 2, commit writes and keep an explicit prepared projection alive. Version 3 adds a nullable subtitle. Compare all original fields, keys and receipts before and after the migration, exercise both binaries on shared rows, check a non-null value survives old writes and start the old image again. Repeat with the actual preceding service release before authorizing a rollback.

Use the manifest from the locally saved OCI image and verify its config digest against the image actually launched. The release rehearsal runs the packaged Linux amd64 migrator and the exact SQL. The candidate workflow separately checks the attested index. Tamper with the binary, SQL, verification query, commit, image digest and manifest identity. Remove a file, add an unlisted one, change the applied prefix in Git and corrupt the synthetic journal. Every mismatch must stop handoff.

Two concurrent migrators must both reach the database before the test releases the advisory lock. Observe the DDL backend holding that same lock, then exercise lock timeout and session loss. Check the remaining catalog and both ledgers. Repeat with an ordinary migration failing after DDL, a completed concurrent index followed by failed version insertion and an invalid unique index. Verify refusal to proceed on an apparently successful empty Up after a grant is withdrawn.

## Optional display

The [cache matrix](integration/cache_test.go) uses the same service inputs with the display extension enabled. Both processes keep their authoritative read and write paths. Exercise TLS name and CA refusals, password denial, the exact Valkey ACL and no unexpected ACL log entries on the positive path. Count actual SELECT calls with pg_stat_statements. A valid hit must succeed even while the database table is blocked. Distinguish a miss, empty data, invalid fields, wrong scope, expired or future samples and an outage.

The permission probe alone can write the synthetic grant file. Wait for 100 Continue to prove admission to body decoding, revoke access and require 403. The application always sees a read-only mount. A slow authorization check must finish before the final age decision.

Coordinate the old SELECT, a committed edit, DEL and a late SET. Observe the released lease before SET and the original timestamp after it. Hold a GET response across its deadline, cancel a caller and exhaust both single-slot pools. Reject a slow source result. Deny SET and DEL independently of the database outcome. Extend a stale key's TTL and require the newer source value once its sample expires.

Pause and stop Valkey. Use fixed arrival times across both processes, both repeated and distinct keys, and an independent active write and readiness request. Observe four blocked reads, fast refusal and the recovered replicas filling and hitting the cache. Read the sent, served, refused, SQL, p95 and p99 observations together. This local workload tests admission and failure recovery. It establishes no fleet quota, production SLO or Redis compatibility.

## Process failures

The [lifecycle exercise](integration/process_test.go) uses the product's compiled Linux image. Compare the container IDs, start times, PIDs and restart counts while stopping and restoring Valkey and PostgreSQL. With PostgreSQL offline require live 200, ready 503 and a refused authoritative read. After recovery read through both processes and verify a new write from the other process. Allow a disposable PostgreSQL instance up to 45 seconds for its own shutdown checkpoint and require exit zero without an OOM kill. Keep the eight-second service deadline separate.

Rotate the application and migration passwords, display ACL, server certificates and CA on disposable stores. Observe an authenticated session across a password change, then require fresh connections. Check the old password against the new trust root and the old root with the new credentials independently. An outdated application must remain live without silently adopting new trust. A wrong cache credential alone still permits authorized reads and readiness. Replace the process under controlled conditions. Check the real migration job reports zero changes and the new application can populate the cache.

For signal timing the [Linux controller](integration/probe/process_test.go) and one app share the private PID namespace of the long-lived network owner. Only the exact application command can receive a signal. Both processes run under UID 65532 without capabilities. Ordinary image smoke separately checks PID 1, entrypoint, resources and mounts.

The [client close check](adoption/testdata/notes/display/services/notes/internal/svc/servicecontext_test.go) keeps its process alive. Prime a real cache connection, reserve a database lease and confirm there is spare capacity. While Close waits for the lease, the cache must already reject work and the database must stop new acquisition. Verify that the outstanding query can still finish. Return the lease and require the pool to close. Removing either client close must fail this check even if every shutdown event is still printed.

1. Establish successful SET and DEL controls and capture Valkey command counters. Hold a real table lock. Observe the waiting write and display read on PostgreSQL. Send TERM and require a refused new request and readiness 503 while liveness is 200. Verify both operations are still blocked before releasing them.
2. Compare the completed read, committed value and single receipt. Require both optional writes to be skipped, unchanged SET and DEL counters, the last HTTP user before client close events, then cache, pool and logger in order. Require exit 0 without an OOM kill and no application sessions.
3. Hold the conditional update of another command, drain admission and force SIGKILL. Require a lost response, exit 137 without OOM, no false clean shutdown, no surviving session and no partial effect. Retry the original keys after restart and check one stored result for each intent. This tests a forced interruption. It makes no promise that an arbitrary hung socket can close gracefully.

Only the local go-zero development mode is supported. Exercise marked headers, a 404 path, rejected bodies, a driver error, bad cache data, cache failures, canceled requests and full admission. Send a fixed public error to the server log and pass the marker in the database error detail. An independent application login verifies the driver received it. Inspect HTTP bodies, headers, trailers, stdout, stderr and the [evidence inventory](../dev/evidence.py). No telemetry exporter or other operating mode is enabled. Requalify all output channels when adding one.

The [response controls](integration/probe/response_test.go) supply a marked 503 followed by a valid 200. The first reply must stop the check. Preserve the observed HTTP status on disclosure or oversize, inspect trailers, and refuse redirects. An unsafe response cannot count as a lost connection during forced exit. Inspect both streams of each store and service before removing its container.

## Local qualification

On 20 December 2026 the implementation at `c5a44c30d7bca681fe57811f8e5a1660b5c79599` passed `just check`, `just foundation` and all 54 required Data cases in one uncached integration run. The host used macOS arm64 with a local Linux engine. The API and stores ran in separate containers. The two signal cases observed exit 0 and forced exit 137 respectively. The checks included actual credential changes and a separate in-process test of both client closes.

With Valkey stopped, two instances received 120 display requests per trial. The repeated-key trial served 14, refused 106 and issued 14 source reads. The multiple-key trial served 8, refused 112 and issued 8 source reads. The p99 times across accepted and refused display requests were 6 ms and 4 ms respectively. Both concurrent edits and readiness checks succeeded. These observations exercise a deliberately small admission budget on disposable storage.

An exported fixture at `0e86b90ffb19e46b70531c84b1e9a7b9b388037c` passed `just candidate notes/notes v0.1.0 BASE_SHA` and offline verification. Its Linux amd64 image ran under emulation. The migration manifest matched the packaged job, three ordered SQL files, service postconditions and application index. The checked binary matched the direct build and ten migration notices were present. On disposable copies the verifier refused a wrong image digest, missing or altered notices, changed SQL or postconditions, a different binary or scan subject, lost execute permissions, a stale manifest, an inconsistent smoke digest, a skipped case and a marker in evidence. The intact copy verified again.

This record covers the local profile and temporary signing key. Require native Linux amd64 verification, the hosted merge result and the actual previous application before making a release decision. A real operator must also qualify identity, network and trust policy, clock error, capacity, receipt retention, failover and a restore against agreed recovery objectives.

## Recovery and evidence

The minimal product builds two compatible stateless APIs. Swap only the second command's ID in `out/local/refs.json`, leaving both tags and image records intact. Require the driver to reject the swap before starting the isolated group. After smoke, the product test checks the selected reference against the recorded ID again. Release verification continues to use the admitted manifest digest.

Both the stateless and data smoke runs require a local image record, the expected checkout and command tag, the observed ID, a non-root identity, and successful health and drain probes. A marked output fails the check. A failed smoke can still leave a built image. Only retire its tag after matching the checkout and rechecking the ID. If the record is unavailable, preserve the tag until you establish ownership. See [container recovery](../deploy/README.md#recovery) for a delayed Docker response.

Use the [PostgreSQL procedure](../internal/platform/postgres/README.md) to investigate target refusals. A failed gate stops handoff. Preserve the last compatible application and data history. Recreate only the disposable test cluster. The [network owner](integration/cluster_test.go) outlives the stores. Cleanup removes containers by exact ID and checks the local image tag still refers to the built image. For interrupted runs verify the namespace and test mounts first.

Check the tested tree, base, run, attempt and named results in `out/reports`. Local Docker runs test the daemon's architecture. A local pass cannot establish hosted merge-commit status, native release-platform behavior, production access policy, recovery objectives or workload capacity.
