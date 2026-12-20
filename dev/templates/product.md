# Local Go services

This checkout stands alone. With Go 1.27.5, check the fresh export from the root before adding any services.

```sh
go mod tidy -diff
go build -mod=readonly ./...
go test -mod=readonly -count=1 ./...
```

These commands also work with committed generated files and require no running infrastructure. Until you add a service, `just list-targets` reports `no services found`. Repository checks and release preparation require at least one service command.

## Start one API

Review `.foundation.json` for the source revision, module path, generator version and selected components. A selected feature has the value `"true"`. Each binary's transitive imports must match its own Postgres, Cache and JetStream YAML sections. The inventory checks the installed files and the original provenance digest before startup. Preserve both provenance files and check the distribution hashes before editing.

Review `mise.toml`, `mise.lock` and the Just recipes. A standalone API uses Go, the checked goctl build and standard Unix utilities. The commands below use mise, Just, Git and Bash. Allow downloads for the initial tool and module installation.

```sh
mise trust
mise install --locked go just
export PATH="$(mise bin-paths go just | paste -sd: -):$PATH"
just tools --api
just add-service solo api
just check
go run ./services/solo/cmd/solo
```

In another terminal run the following commands.

```sh
curl -i http://127.0.0.1:8080/readyz
curl -i -H 'Content-Type: application/json' --data '{"value":5}' http://127.0.0.1:8080/v1/double
```

Expect HTTP 200 with `{"result":10}`. Stop with Ctrl-C. No database or external service is needed.

### Check the first business edit

Edit `services/solo/internal/logic/doublelogic.go` and run the HTTP test from the project root.

```sh
go test -mod=readonly -count=1 -v -run '^TestHTTPOperation$' ./services/solo/internal/handler
```

The test posts `{"value":5}` to the real handler in memory and expects HTTP 200 with `{"result":10}`. Changing the multiplier to 3 should report 15 instead of 10. For a remote operation the test supplies a fixed RPC reply and checks the forwarded value. It needs no running peer or store. The separate image smoke probe exercises the built command.

Look for `--- PASS: TestHTTPOperation`. The PR gate requires that case in each selected API handler package. Full verification through `dev/verify.py` requires it for every API. When retiring Double, keep the test name and replace its request, handler and expected response with a real operation from that service. Update the image probe separately.

For an existing API, create a matching service in a disposable export of the new starter, including the same peer and store options. Compare `services/NAME/internal/handler/operation_test.go` with your own tests. Add the case to an existing test file or copy it to a new file, adjusting imports, wiring and assertions before adopting the gate. Regeneration leaves existing tests untouched and does not backfill them.

## Add a pair or a worker

For a worker, Go with the module dependencies is enough. Run `go run ./dev/generator add-service pulse worker` and `go run ./services/pulse/cmd/pulse`. With Just, use `just add-service pulse worker` and `just run pulse`. The worker logs ticks and provides no durable delivery.

Adding an API against an existing RPC peer requires goctl and Buf to read the peer's descriptor. Creating an RPC service requires the full generator set. Use the same setup for `just generate` and `just check` whenever the project contains an RPC service.

```sh
mise install --locked go just protoc buf
export PATH="$(mise bin-paths go just protoc buf | paste -sd: -):$PATH"
just tools
just add-service maths rpc
just add-service calc api --rpc-client=maths
just check
just run maths
```

In another terminal run `just run calc` and repeat the requests above. Both APIs default to port 8080. Edit `services/solo/etc/solo.yaml` before running both. Calc returns 503 when Maths is down. Its `/livez` stays healthy.

## Add a durable command

The starter's `new-project` command accepts the following options in any combination. Cache remains independent. Each command selects its own resources. Only the installed options and their prerequisites can be used when adding services.

| Export option | Includes | First use in this product |
| --- | --- | --- |
| `--idempotency` | PostgreSQL, key validation and a receipt migration | `just add-service records api --idempotency` |
| `--jobs` | PostgreSQL, River migration support, grants and a typed job | `just add-service reminders worker --jobs` |
| `--jetstream` | Wire bindings, broker client and provisioning guide | Use the client from a durable worker with its own PostgreSQL selection |
| `--outbox` | Jobs, JetStream, transactional enqueue, separate relay and repair helpers | `just add-service records api --outbox --idempotency` if both options are installed |
| `--inbox` | PostgreSQL, JetStream, receipt and quarantine SQL, redrive helpers and reconciliation command | `just add-service history worker --inbox` |

Use one row at a time with an unused service name. The API still serves the sample calculation. You own the protected write, authorization, event, result and smoke assertions. The generated job, publication authorization and subscriber callbacks return errors until you implement them. **Finish those callbacks and probes before admitting real work.** Ordinary builds and tests require no running infrastructure.

To attach a command to an existing owner, use `just add-worker records poll` for a disposable ticker. For a durable consumer run `just add-worker records receive --preview --inbox`. Review the planned files, roles and smoke cases. Remove `--preview` to apply. A repeated identical selection preserves the edited files. A conflicting selection requires manual review. This operation adds commands and append-only migrations. It leaves the existing serving code and its resource requirements intact. Check `just list-targets --json` and review each new command, YAML, smoke case, database policy and SQL file.

### Add publication to an existing jobs worker

With Outbox installed, keep the edited `reminders` worker and add a separate publisher in the same service.

```sh
just add-worker reminders relay --preview --outbox
just add-worker reminders relay --outbox
just list-targets --json
```

In the reverse order, use `just add-worker reminders local --preview --jobs`, review the diff and repeat without `--preview`. Use a single command per queue and scale it with replicas. The generator rejects a single executor selecting both queues. An API, RPC service or Inbox subscriber selecting both gets two executors, `NAME-jobs` for local work and `NAME-worker` for publication. The subscriber receives both the job inserter and the publication callback for its transaction.

Review the change to `services/NAME/internal/jobregistry/registry.go` and rebuild **both** commands. This generated file gives each leader the other queue's argument types for rescue. The local process uses only PostgreSQL. Give broker credentials to the relay and start it when JetStream is available. If an older product lacks the registry, compare a fresh scaffold with the edited commands and adopt the registry and its calls together before adding a queue. Split any combined executor first. Preserve callbacks and applied SQL.

Deploy compatible readers on every replica before allowing inserts of a new kind. Keep aliases, decoders and matching retry settings for every version that can be retried or restored. Stop old replicas even if the table is empty. Before rollback stop incompatible writers, reconcile outstanding work and keep compatible workers running until the rollback version can handle all retained history.

### Wire and provision

1. Review `services/NAME/postgres.json`. On a fresh database use [the PostgreSQL instructions](#select-postgresql), adding `-v roles=worker` for a worker-only owner or `-v roles=app,worker` for a producer and relay. Use the same values as the policy. Provide separate credentials for the migrator and each role. Apply `just migrate NAME` once per owner, verify grants, then grant CONNECT to each runtime role. The migration tool installs River only for owners selecting it. Keep applied SQL unchanged and append higher versions. For an existing database, provision only missing roles and privileges before applying the upgrade.
2. With `--idempotency`, the editable context exposes `RequestKey` and checks PostgreSQL. Double still calls a compatible RPC peer for every valid request and requires its health check. To support local replay, implement [a protected write](#make-a-retry-safe). Authorize the caller and compare the scoped key and normalized intent with the saved receipt before any peer lookup. Check the replay columns and lookup permissions under the serving login at startup and on each readiness probe. Keep the API ready during peer loss only when it can serve that path.
3. With `--jobs`, use the service's `internal/tasks` type and `Jobs.InsertTx` on the winning transaction. Implement the job under the worker's deadline. Keep the compatibility sample in `tests/compatibility/jobs` and the associated reader test. All potential maintenance leaders must recognize every retained kind.
4. With `--outbox`, build a versioned event, call `ServiceContext.Enqueue` on that same transaction and save the job ID and immutable binding. The worker must check the authorized destination, producer, subject and binding. Configure certificates and streams following `deploy/nats/README.md`. Only the worker gets broker credentials. Start `just run records` and `just run records/records-worker` separately.
5. With `--inbox`, set stream, subject, durable, logical consumer and generation in both worker configurations. The worker checks Inbox and quarantine grants before pulling. Add `inbox.CheckPermissions` to existing editable consumers and check your own effect tables under the same startup deadline. In `apply`, validate the event and call `inbox.ApplyTx` to commit the effect and receipt together. A required follow-up uses `--inbox --outbox` on the same worker selection. Enqueue through the supplied callback inside the effect transaction. The relay runs separately. Give the recovery command its own read-only broker identity.
6. Supply the owner verification query, broker definitions and [durable probes](deploy/README.md#durable-workers). The generated durable smoke test deliberately fails until it observes a real effect. Exercise restart, ambiguous commit, broker outage, redelivery, exhaustion and termination before enabling writers.

### Recover and retire

Register the approved stream generation once with `go run ./services/history/cmd/history-reconcile -init -start 1`. Replace 1 with the agreed inclusive start sequence. Schedule `just run history/history-reconcile` independently of `just run history`. Each bounded pass records coverage and prints a report. Alert on stale completion, unreadable advisories, open ranges, rising quarantine and a shrinking interval to the earliest expiry. Reconcile retained originals and producer records before changing a stream generation. Use `internal/platform/inbox/redrive` only with a trusted operator approval, a finite budget and the service's own matching and effect callbacks.

Watch the oldest waiting job and retained cancelled or discarded work. For failed publication, use `internal/platform/outbox/repair`. Inspect the retained stream with `repair.Inspect(ctx, js, pub)` outside a transaction. In a bounded transaction, use `repair.Lock(ctx, tx, jobID)` to compare the original job and immutable binding. Verify the approved stream generation and full coverage before calling the locked case's `Retry(ctx, client, evidence)`. Record the operator decision on the same transaction. An unexplained gap needs investigation. Preserve the same event identity and bytes throughout.

For missing components, start from a committed product. From a trusted starter checkout with the recorded baseline and approved successor, run `python3 -IB dev/component.py preview ../acme records outbox "$approved" ../records-plan`. Review the staged product, permissions, installation and return patches following the starter's `dev/component.md`. After deployment, stop new obligations, reconcile jobs and quarantine, and close replay and restore windows before removing credentials or commands. Preserve migration history.

## Add a feature

Choose a lowercase service name beginning with a letter, using at most 31 letters and digits. Select an existing RPC peer when creating an API. The generator injects one typed client. For a customized peer implement the business call explicitly in the new service. Service and protobuf package names are fixed at creation.

Edit the appropriate file under `api/http` or `api/proto`. Start with a static JSON POST or unary method. Add this inside the service in `api/http/solo.api`.

```text
@handler Repeat
post /v1/repeat (DoubleRequest) returns (DoubleResponse)
```

Run `just generate`. Review the contract diff and implement the new operation in `services/solo/internal/logic/repeatlogic.go`. Return an explicit response. Check required pointer fields before use. Add tests beside the code, then run `just fmt` and `just foundation`. For RPC evolution keep old fields, add optional fields or methods and review compatibility with `just contracts BASE_SHA` after committing the change.

Handlers translate input and public problems. Check authorization before reading a protected body. Keep domain decisions independent of the framework. ServiceContext owns selected connections and supplies dependencies. Do not edit generated routes, HTTP types, RPC servers or shared bindings. The generator preserves existing handlers, logic, configuration, commands and service contexts. Review removed operations and reconcile edited signatures manually. Commit service.profile with each generation. Use a single writer. On conflict restore the last generated version from Git and apply the change to the contract instead. Restore the last clean commit on interrupted publication. Review .foundation.json before adopting future template changes.

If generation reports a missing `services/NAME/service.profile`, restore that profile from your last good revision or backup. Commands, smoke directories, migrations, Go source and contracts all identify services. A README alone is fine. Run `just generate` to rebuild missing routes or bindings even if the project cannot compile yet. An unexpected Go file under an RPC service's `internal/gen/NAMEv1` or event producer's `internal/gen/events/NAME` blocks generation. Review it and move handwritten code elsewhere. The generator never removes it.

## Add an event schema

Event generation also requires Buf and the pinned protoc-gen-go. Use the full tool installation above. Use the name of the service that produces the event. For example, after creating `ledger`, add `api/events/ledger/events/v1/entry_recorded.proto`.

```protobuf
syntax = "proto3";

package ledger.events.v1;

message EntryRecorded {
  string entry_id = 1;
}
```

Run `just schema` to lint each nonempty Protobuf module. Run `just generate` and commit the source, `internal/gen/events/ledger/v1/entry_recorded.pb.go` and `services/ledger/service.profile`. The generator supplies the Go import path under your module and the package name `ledgereventsv1`. Check the committed change against the previous commit with `just contracts BASE_SHA`. Preserve the source and readers while any supported release, retry or recovery path can use them.

## Select PostgreSQL

An explicit or implied `--postgres` selection installs the constructor, `deploy/postgres.sql`, `dev/migrate` and `just migrate`. Other commands need no credentials. Check `.foundation.json` and `just --show migrate` before using this path. Use the same lowercase identifier for the service and its new database. The example below uses `ledger`. It assumes a dedicated local PostgreSQL 18.7 cluster with TLS, a trusted IP certificate, SCRAM and restricted access to other databases.

1. Run `just add-service ledger api`. Edit the HTTP contract, run `just generate` and implement the new operation in the editable scaffold. Keep service.profile generated. Add a `Postgres postgres.Config` field to the command config and the mapping below to its YAML. Use the module's `internal/platform/postgres` package. Supply files only to the process that needs them.
2. In ServiceContext call `postgres.NewPool(ctx, "ledger", c.Postgres)` under a two-second startup deadline. Keep the pool private. Check the real projection, including columns used for filtering, under the application role before serving. On failure close the pool. Recheck under the request deadline at readiness. Keep liveness independent. Use manual parameterized SQL with a fixed schema. Bound Acquire separately inside the total operation deadline. Release after Scan. Drain active requests before closing the pool and stop logging last.
3. On a fresh cluster an operator runs `psql -X -v owner=ledger -d postgres -f deploy/postgres.sql` as the provisioning identity. This creates a new database and two logins without passwords. Provision distinct SCRAM passwords through a protected channel such as interactive psql `\password ledger_migrator` and `\password ledger_app`. Never add a password to the command line. Review login policy and existing PUBLIC grants on all other databases. The script does not change neighboring databases.
4. Create `services/ledger/migrations/00001_initial.sql` with `-- +goose Up`, qualified DDL and only the required grants to `ledger_app`. Run the following in a clean environment without PG-prefixed variables. Use a protected migrator password file. Set the application password file separately. After a successful first install the operator runs `GRANT CONNECT ON DATABASE ledger TO ledger_app;` and tests a new login. No automatic migration runs in the API.

```yaml
Postgres:
  Address: 127.0.0.1:5432
  Database: ledger
  User: ledger_app
  PasswordFile: /run/ledger/password
  CAFile: /run/ledger/ca.crt
  MaxConns: 4
```

```sh
export DATA_ADDRESS=127.0.0.1:5432
export DATA_CA_FILE=/run/migration/ca.crt
export DATA_PASSWORD_FILE=/run/migration/password
just migrate ledger
just list-targets --json
just check
```

Expect an applied count and zero on an unchanged repeat. A target refusal means the database, login, primary status, privileges or search path needs review. A failed migration can leave earlier files committed. Stop rollout, inspect `migrations.goose_db_version` as migrator and preserve data and applied SQL. Return only to an application that still understands the stored values. Add a correction in a later migration. Never automatically apply Down.

## Make a retry safe

Define authorization, the accepted response and the lifetime of an operation key before accepting writes. Check current access on every call, including replay. Take the principal and resource scope from a trusted source. The local scaffold supplies no authentication.

1. Reserve connection time, a commit budget and a caller response margin under one deadline. Acquire once, start an explicit Read Committed transaction and pass the same `pgx.Tx` to each write.
2. Claim a unique operation key within the authorized scope. Save the original intent and enough data to reconstruct the accepted result. After an insert conflict, read the winner in a separate statement. Reject different intent. Return an accepted replay without another update or commit.
3. Use a conditional update on the expected revision. A stale revision rolls back the claim. Only a confirmed commit makes the new result available. Roll back unfinished work with an independent, bounded cleanup context before returning the connection.
4. On an uncertain commit with a working HTTP connection use `web.OutcomeUnknown`. Resolve the same key against the primary. A missing row can mean the first transaction is still in flight. Any retry must go through the same unique claim. Retain the receipt throughout the retry and recovery window.

## Package a schema change

Use five digits, an underscore and a lowercase name ending in .sql. Version zero is reserved. Preserve every committed migration and append higher versions. Start an ordinary file with `-- +goose Up` on its own unindented line. Write complete semicolon-terminated statements. Keep transaction control with Goose. Environment expansion, block comments and ambiguous directives are outside this profile. Use a separate `-- +goose NO TRANSACTION` before Up only for one concurrent index on an app table, with a simple unqualified index name. Review the definition and residue before retrying.

Commit a `services/ledger/verify.sql` containing a single read-only SELECT that returns exactly one boolean. Check the required columns, constraint definitions, indexes and effective application rights. The full contract step compares the previous SQL prefix and runs the pinned Squawk 2.75.0 for PostgreSQL 18. The first use needs Python 3.11+, curl and access to the release binary. The tool verifies its SHA-256 before use.

```sh
just check-migrations "$base"
just migration-bundle ledger/ledger "$image_digest" ../ledger-schema
```

Use the real digest from the tested image. The command stages a new migration directory. Keep the externally approved manifest digest and immutable SQL even if rollout fails. A local package only rehearses the handoff. See [schema release and recovery](docs/operations/release.md#postgresql-artifacts) before any deployment.

## Select a cache

An export with `--cache` includes the direct client in `internal/platform/redis` and `deploy/valkey.conf`. It can stand alone. Check the command's imports and add the matching Cache mapping only to that command. For a service called ledger use the following local values.

```yaml
Cache:
  Address: 127.0.0.1:6380
  User: ledger_display
  PasswordFile: /run/ledger/cache
  CAFile: /run/ledger/ca.crt
  MaxConns: 2
```

Mount the CA, server certificate and key and a private users.acl at the paths in the server configuration. Disable the default login and use a separate operator. Start the application ACL with no commands and no keys. Grant GET, SET and DEL for the exact display prefix only. Use Valkey 9.2.2 on an isolated loopback. Provision each secret separately. Keep cache data disposable.

Use `redis.NewClient("ledger", c.Cache)` once per process. Close after the last request. Keep the optional store out of readiness. Bound concurrency before GET and rate before the source. Never issue SET with zero lifetime. Check access, representation identity, size and sample age after waiting. Use the time before an authoritative read. Include clock error in the bound. If the bound cannot be established, bypass reuse and keep the same source limits. Return 503 on insufficient source capacity or freshness.

Release the database connection before optional cache writes. Only a confirmed new change may trigger a best-effort DEL. Replays, uncertain outcomes and shutdown skip it. Keep prices for purchase, stock, permissions and operation receipts outside the display cache. Change the prefix after incompatible changes or a lost source history.

## Verify the product

Run `just --list` for the grouped commands. `just generate` and `just check` verify the tools needed by all service profiles and event schemas. Neither command installs missing generators. For a timer worker use Go, Just, Git, Bash and standard Unix utilities. For standalone APIs add `just tools --api`. Event schemas add Buf and protoc-gen-go. For RPC or explicit `just verify-tools`, use the [full generator setup](#add-a-pair-or-a-worker).

For image and smoke commands add the locked jq. Before full repository verification run `mise install --locked`, put the directories from `mise bin-paths` on PATH and run `just tools`. Use `just doctor` for the full generator setup or `just doctor image` for Docker and jq.

Use `mise lock --check --platform linux-x64,macos-arm64` to check the platform records after updating the tool list. Keep required private proxy settings in the local environment and out of shared logs.

Product PRs run the composable PR gate ([dev/pr_gate.py](dev/pr_gate.py)) on one runner without a template checkout or a second export. Keep `dev/policy/mode` set to `product`. Preserve the module name and source commit in `.foundation.json` and the initial inventory in `.foundation-files.json`. Its hashes describe the files as delivered before product edits. Review both files together when upgrading the starter.

Use `just test solo` while editing and `just pr-fast` to run the composable PR gate locally against `origin/main`. `just pr BASE_SHA` forces the complete gate. Both paths include documentation checks when Markdown changes. Local history scans end at the tested commit. A hosted PR scans through the contributor head and checks the merge checkout. Require the `repository-required` status on `main`; use `strict_required_status_checks_policy: false` with a fast post-merge guard on personal repositories or enable GitHub Merge Queue on organization repositories. A failed full check blocks candidate preparation until the repair passes.

Service contracts and generated hashes live in the service tree. Update the editable black-box checks in `services/<service>/smoke/<command>` as public behavior changes. Run `just build solo` to produce `out/bin/solo/solo/app`.

The only nested module is [dev/tools](dev/tools/go.mod). Keep it free of Go source and replacements. It pins goctl, both Protobuf plugins and govulncheck separately from the service graph. Review `go -C dev/tools list tool`, update the tool module and its sums together, then rerun `just tools`, `just audit-tools` and `just check`. From a clean commit, run `just security` to scan both modules, the four tool targets and installed generator binaries.

Initialize Git and commit the project after adding a service. Configure [private reporting](SECURITY.md) and review both workflows and the policies under `dev/policy` before enabling CI. Assign a product security owner for [risk acceptance](SECURITY.md#risk-acceptance). The product starts with no scanner exceptions.

Run the full checks on a Linux amd64 runner with Docker, Compose, Buildx, Python 3.11+, Bash, Git and network access to public tools and advisory databases. Run `just audit-tools`. For a JetStream selection, also run `bash dev/tools.sh messaging` to install the pinned NATS server and CLI. Then run `just doctor release`. On the first clean root commit run `just bootstrap`. For later changes use `just pr BASE_SHA` with the full prior commit ID available locally. Check `out/reports/checks.json` after success.

Run `just smoke solo` for one [containerized check](deploy/README.md). Read the [image contract](build/README.md) and [candidate guide](docs/operations/release.md) before preparing a release.

When upgrading an existing API, review three files under `services/NAME/` together. Check the dependencies in `internal/svc/servicecontext.go`, the readiness callback in `cmd/NAME/main.go` and the outage expectations in `smoke/NAME/smoke_test.go`. Regenerating bindings preserves these files. Remove `WaitForPeer` from older probes. Poll readiness before making a request and fail on an unexpected response. Never retry a write to wait for startup.

* For remote Double require `peer.Ready` alongside any required pool check and use `probe.HTTP`. With the peer down expect 200 from `/livez` and 503 from both `/readyz` and Double, even with `--idempotency`. Restart the peer and verify recovery without restarting the API.
* If a custom RPC contract leaves Double local, keep the typed client but omit its health check. Use `probe.HTTPWithLocalOperation` to expect 200 from readiness and Double during the outage. Keep checks for any required database.
* For a service with real local replay, replace the older `HTTPWithLocalReplay` probe with `HTTPWithLocalOperation` or a service-owned probe. Verify that an authorized retry returns the saved result and a new intent fails within budget during peer loss. Deny a required replay read and verify readiness closes.

For a data service use the [isolated data smoke](deploy/README.md#data-commands) with its exact command ID. The driver provisions its own short-lived credentials and fresh stores. A full release check additionally requires the committed schema verification query. Interactive Compose groups are stateless. Supply your own protected local resources to `just run` for direct use.

On SIGTERM refuse new operations and readiness while keeping liveness available until the listener closes. Let accepted work complete or roll back under its deadline. Skip optional cache writes as soon as shutdown is observed. Close the cache and then the pool only after the final handler has returned. Stop the REST server's logging last. After a forced exit, verify server sessions and reconcile by the original operation key.

## Recover a product edit

For a failed export keep the last intact project. Recreate a separate export from its recorded revision and selection. Compare the module, policy, constructor, migration tools and recipes as one set. Restore consistent inputs, keep your editable logic and every applied migration, regenerate twice and exercise the resulting binaries. Review conflicts before applying changes. Preserve existing database and operation history throughout.

## What the template checks

The template's adoption check adds the first API to a freshly exported project inside a Linux amd64 container. It mounts the product and an empty tool cache. The source checkout, its generators, Docker credentials and the Docker socket stay outside. The check uses the Go image pinned in the Dockerfile and verifies the Linux mise binary against the workflow checksum. It installs the locked generation tools, adds the service and regenerates it twice. A second container exercises a worker project with the same temporary cache.

The plain Go test uses the committed API and worker projects and a separate module cache. After downloading dependencies it probes the API, waits for worker ticks and checks shutdown with external networking disabled. Product bootstrap and image checks run separately with a local Docker daemon. An emulated run on macOS is development evidence. Use native Linux amd64 for release checks.

## Limits

Local loopback only. No identity or remote trust. Public operations take one uncompressed UTF-8 JSON object within MaxBytes. Errors use application/problem+json. RPC and HTTP handlers must cooperate with cancellation. Use `-f` with a different YAML file when running binaries directly. The root module, mise.toml, Just recipes and generator checks pin the build inputs. Keep product credentials outside source control.
