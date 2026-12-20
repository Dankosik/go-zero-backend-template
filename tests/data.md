# Data acceptance

Run the following on the committed template revision with the [locked tools](../docs/development/README.md#set-up-the-tools) and a local Docker Engine. No database URL, password or published port is required.

```sh
just tools
go test -count=1 -tags=data -timeout 15m -v ./tests/integration
```

The full template gate requires the [named cases](../dev/policy/data-tests.txt). It rejects a skip or missing case. The [outer test](integration/data_test.go) checks the selected Linux probe actually ran. A probe timeout, unavailable real dependency or missing positive control fails the gate. Use `just verify-change BASE_SHA` to exercise routing and `just pr BASE_SHA` on a clean revision for complete verification. The local image by itself carries no release authority.

## From export to HTTP

1. Export `example.org/library` outside the checkout with PostgreSQL. Verify the migration tool and recipe. Remove the tool and require inventory failure. The [single input set](adoption/testdata/notes) never enters a clean distribution. Run `just add-service notes api`, install the contract, generate, copy the editable files and SQL, then generate again. No manual service.profile edit is permitted.
2. Build the actual non-root image with the product's image recipe. Keep the application, operator, migration job and test probes separate. The network owner has networking disabled. Start a fresh PostgreSQL 18.7 server on the shared loopback. Provision independent logins for two databases. The only TCP rule requires SCRAM over TLS.
3. Check startup without a schema, then reject an overprivileged migrator. Verify neither created objects. Apply the first SQL and repeat with zero changes. Insert synthetic data as a separate step. Read two logins and the catalog to confirm operator and object ownership. Reject DDL, TEMP, access to the version ledger, future tables, routines, sequences and the neighboring database with SQLSTATE 42501. Check MAINTAIN explicitly.
4. Force a new physical session for each changed login setting. Reject a wrong authority and an incorrect IP SAN with distinct TLS failures. Observe the rejected migrator through pg_stat_activity while the process remains alive.
5. The public test operation `POST /v1/notes/get` accepts strict JSON such as `{"id":1}`. The isolated service chooses space 1. Check the returned title and revision. Revoke SELECT on space_id used only in the predicate. Require readiness to change from 200 to 503 and back to 200 without restarting, with liveness available. Hold a real table lock, observe the blocked backend, require a bounded refusal and a successful next read.

## Recovery and evidence

Use the [PostgreSQL procedure](../internal/platform/postgres/README.md) to investigate target refusals. A failed gate stops handoff. Preserve the last compatible application and data history. Recreate only the disposable test cluster. The [network owner](integration/cluster_test.go) outlives the stores. Cleanup removes containers by exact ID and checks the local image tag still refers to the built image. For interrupted runs verify the namespace and test mounts first.

Check the tested tree, base, run, attempt and named results in `out/reports`. Local Docker runs test the daemon's architecture. A local pass cannot establish hosted merge-commit status, native release-platform behavior, production access policy, recovery objectives or workload capacity.
