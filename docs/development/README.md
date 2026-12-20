# Developer workflow

[Overview](../../README.md) · [Generator design](../../dev/README.md) · [Local dependencies](../../deploy/README.md)

Start with the [first request](../../README.md#first-request). Go 1.27.5, Git and network access to download modules suffice for normal builds and tests. The services need no running infrastructure. Run `just --list` to see development, setup and verification commands.

## Set up the tools

For a standalone API use the [short product setup](../../README.md#create-a-product). Workers can start with `go run ./dev/generator add-service pulse worker`. `just check` verifies the generators required by the product's profiles and event schemas. Events add Buf and protoc-gen-go. Use the full setup below for this template, products with RPC services and `just verify-tools`.

The following install selects the generators. The full `mise install --locked` also provides Lychee for offline link and fragment checks. Keep required Go proxy settings in the process environment for isolated builds. Do not copy private endpoints or credentials into the repository or verification logs.

```sh
mise trust
mise install --locked go just protoc buf
export PATH="$(mise bin-paths go just protoc buf | paste -sd: -):$PATH"
just tools
just check
```

See the [pins and generation policy](../../dev/README.md). Run commands from the module root. If unrelated global mise tools interfere with the lock, set `MISE_CONFIG_DIR` to an empty directory in your session before installing. For settings inherited from a parent directory, set `MISE_CEILING_PATHS` to the absolute path of the project’s parent. Put the paths printed by `mise bin-paths` before system tools. Avoid running multiple generators against the same checkout.

## Create and extend a product

```sh
just new-project example.org/measure ../measure
cd ../measure
mise trust
mise install --locked go just protoc buf
export PATH="$(mise bin-paths go just protoc buf | paste -sd: -):$PATH"
just tools
just add-service maths rpc
just add-service calc api --rpc-client=maths
just add-service solo api
just add-service pulse worker
just generate
just foundation
```

Use an unused path under an existing parent outside the template. Use a lowercase service name beginning with a letter, up to 31 ASCII letters and digits, excluding Go keywords, internal, vendor and testdata. Each service gets one primary executable. Selecting a client requires an existing RPC profile. No peer process starts implicitly.

Run `just run maths` and `just run calc` in different terminals. Wait for readiness and call the API.

```sh
curl -i http://127.0.0.1:8080/readyz
curl -i -H 'Content-Type: application/json' --data '{"value":5}' http://127.0.0.1:8080/v1/double
```

The expected response is `{"result":10}`. Stop Maths to exercise a 503. Restart it and wait for readiness. Stop Calc before running `just run solo` on the same default port. Change ListenOn in the corresponding service YAML and update the caller's Peer.Target when moving a peer. To run a worker use `just run pulse`. It logs each tick and stops with Ctrl-C.

## Add an HTTP operation

Add these lines **inside** the existing service block in `api/http/solo.api`.

```text
    @handler Triple
    post /v1/triple (DoubleRequest) returns (DoubleResponse)
```

Run `just generate`. Inspect the new handler, logic and updated routes. The generated handler checks the envelope. Business code decides which fields are required. Replace the editable `Triple` method in `services/solo/internal/logic/triplelogic.go` with the following code. Remove the now unused `errors` import and add `net/http`. The starter's `failure` type is defined beside Double.

```go
func (l *TripleLogic) Triple(req *types.DoubleRequest) (*types.DoubleResponse, error) {
    if req.Value == nil {
        return nil, failure(http.StatusBadRequest)
    }
    return &types.DoubleResponse{Result: int64(*req.Value) * 3}, nil
}
```

Keep transport translation at the edge for larger features. See [Quotes](../architecture/README.md#implemented-local-path) for a pure use case with one injected lookup. Add focused tests for missing, zero, signed and boundary values. Re-run generation to verify your edit.

```sh
just fmt
just generate
just check
just run solo
```

In another terminal expect `{"result":15}` for the first request and a 400 problem for the second.

```sh
curl -i -H 'Content-Type: application/json' --data '{"value":5}' http://127.0.0.1:8080/v1/triple
curl -i -H 'Content-Type: application/json' --data '{"value":1,"value":2}' http://127.0.0.1:8080/v1/triple
```

## Add a unary operation

In `api/proto/maths/v1/maths.proto`, add `rpc Triple(TripleRequest) returns (TripleResponse);` inside MathsService and these messages at file scope.

```proto
message TripleRequest {
  optional int32 value = 1;
}

message TripleResponse {
  optional int64 result = 1;
}
```

Run `just generate`. Implement the new method in `services/maths/internal/logic/triplelogic.go`. Return InvalidArgument for a missing value and construct the explicit result as in Double. Use the generated `Peer.Triple` with the request context in the caller's adapter. Validate the response before exposing it. Keep the existing method for older callers. Run `just schema` and `just foundation`. After committing the changes, compare to a prior revision using `just contracts BASE_SHA`. For releases also exercise real mixed-version calls.

## Routine checks

`just fmt` formats Go files. `just build` builds all packages, `just test` runs uncached ordinary tests and `just check` adds tool, formatting, dependency, schema, regeneration, import and vet checks. `just foundation` adds the race detector and the template's [tagged subprocess suites](../../tests/foundation.md) when present. Generated products have their own tests. Review the changes to contracts, profiles, generated files and editable scaffolds together.

On a committed template with local Docker, run `just messaging` to install the pinned generators and broker tools and exercise the [required Messaging cases](../../dev/policy/messaging-tests.txt). Use the [Data procedure](../../tests/data.md) separately for Notes and the four Data exports. Both inventories are required for full template verification. During iteration, with the tools active, run an individual case such as `PATH="$PWD/.tools/bin:$PATH" go test -count=1 -tags messaging -run '^TestDeliveryAndReconnect$' ./tests/integration/jetstream`.

## Verify a change

During iteration run the closest package test or `just test quotes`. Commit the change before reproducing CI. On a clean checkout use `just verify-change "$BASE_SHA"` to apply the [profile rules](../../.github/workflows/README.md#profiles), or `just pr "$BASE_SHA"` for all phases including documentation. Use the exact tested merge and the event base when investigating a PR. A local scan uses `base..tested` while the hosted PR uses `base..head` and also checks the merge checkout.

Use `just list-targets` for service/command IDs. `just build S` and `just run S` select the primary command S/S. For another role use its full ID. The native output is `out/bin/S/C/app`. Repository tools live under `out/bin/_tools/dev`. Use `just test S` to test a specific service. A new process must be a complete Go package in `services/S/cmd/C` with a readable `services/S/etc/C.yaml` and a [probe](../../deploy/README.md). Use `just add-worker S C` for a disposable ticker or select a [durable command](../../dev/templates/product.md#add-a-durable-command). Keep the primary profile generator-owned.

Before repository verification run `mise install --locked` and activate the full set. Use `just doctor` for generation and `just doctor image` for local containers. Before `just doctor release`, run `just audit-tools`. For the template or a product with JetStream, also run `bash dev/tools.sh messaging` to install the pinned server and CLI. The full gate installs these tools itself. It needs Python 3.11+, Bash, Git, curl, a race-capable C compiler, a local Docker daemon with Buildx and Compose, network access to public dependencies and several GB of temporary storage. Linux amd64 installs checked CLI plugins in an isolated configuration. No GitHub token is required locally.

On a clean checkout with full history use a distinct full baseline commit. To reproduce a GitHub pull request, use its exact merge SHA as HEAD and the event's base SHA. Pass that base to each command below.

```sh
just verify-source "$BASE_SHA"
just contracts "$BASE_SHA"
just audit-tools
just security
just verify-images
just pr "$BASE_SHA"
```

The last command runs the complete gate. On an initial root commit use `just bootstrap`. Only the source template offers `just new-project` and `just verify-product`. Run `just --list` inside the exported project to see its service commands. Use `just image S/C`, `just smoke S/C` and `just up S/C` for local iteration without a release. See the [CI policy](../../.github/workflows/README.md), [recovery instructions](../../tests/repository.md) and [candidate guide](../operations/release.md).

## Choose a new product

Use the [export options](../../README.md#choose-data-integrations) once, from the template root. Install generation tools in the new product. Run `just add-service solo api` and then add any stateful service. The latter owns its SQL and editable wiring. Check the per-command result with `just list-targets --json` and the [data checks](../../tests/data.md). A Go module dependency alone never activates a store. Test the edited logic and preserve the original bytes of every migration.

An export failure leaves the destination unpublished. For an existing product compare two fresh exports under different names. Apply a reviewed change to the original input set, selected integrations, metadata and toolchain together. On conflict stop and preserve product edits. Never copy a fresh export over a live project.

## Add durable messaging

For a new product, select the shared assets at export. Then choose the processes that use them. This example gives one owner an API, a publication worker, a consumer and a reconciliation command.

```bash
just new-project example.org/records ../records --outbox --inbox --idempotency
cd ../records
mise trust
mise install --locked
just tools
just add-service records api --outbox --idempotency
just add-worker records receive --preview --inbox
```

Inspect the planned SQL, durable worker roles and smoke cases. Apply the change and check the command inventory.

```bash
just add-worker records receive --inbox
just list-targets --json
```

Expect `records/records`, `records/records-worker`, `records/receive` and `records/records-reconcile`. The service author defines the business operation, event contract and recovery policy. For an edited product missing a component, follow the [preview, installation and return procedure](../../dev/component.md). Preserve applied migrations and resolve outstanding work before retiring any command.

### Implement a feature

1. Choose the owner of state and the public contract. Define the HTTP operation, RPC method or event schema.
2. Run the pinned generator. Read the file ownership summary. Implement the operation in the editable logic and service adapters.
3. Add a migration for a schema change. Define when to emit an event and how to handle retries.
4. Write a business test and a failure case. Use the existing transport and dependency checks.
5. Exercise the built service and its neighbors. Review the generated diff before submitting.

## Future commands

The following examples describe later stages. Separate integration, end-to-end and resilience recipes and an automated upgrade engine remain planned.

### Run a local stack

```bash
just up
just migrate
just run orders
just observe
```

Resolve the selected service's actual dependencies. The source template also offers a planned `just demo` for the whole reference shop. The clean product keeps only its own services. Monitoring is optional.

### Check a release

```bash
just check
just test
just integration
just e2e
just resilience
just pr "$BASE_SHA"
```

Set `BASE_SHA` to the full comparison commit before the final command. The [test plan](../../tests/README.md) defines the evidence each command must produce. The [CI design](../../.github/workflows/README.md) uses the same tasks.

### Upgrade a product

Record the source revision, generator version, options and product module path at creation. Reconstruct the old and new starter from trusted revisions. Compare both against a clean product checkout and present a reviewable three-way patch. Keep the product untouched on conflict. Review later services individually because their scaffolds may have changed.

Run the product's verification and compatibility checks before advancing its recorded revision. Keep a rollback commit and the old generator inputs until the new product version is validated. Runtime dependency updates and repository template upgrades have different review paths. See [ADR 003](../decisions/003-distribution.md). See the [one-step upgrade window](../decisions/007-release.md).

## Adopt PostgreSQL

Start with a [new export](../../README.md#add-a-database-to-one-service). Keep the service profile under generator control. Change the API contract, generate the editable stubs, implement the handler, logic and persistence, then regenerate twice. Compare existing SQL and edited scaffolds byte for byte. Follow the [operating procedure](../../internal/platform/postgres/README.md) before starting a writer. For existing products compare two clean exports, review the patch and keep a copy of every service-owned file.

Run `just smoke S/C` for the [isolated store checks](../../deploy/README.md#data-commands). A new service owns its smoke operation and SQL. Use `just run S/C` for an explicitly provisioned local environment. A neighboring API should still pass its own build, tests and smoke run while the stores are stopped. See the [process tests](../../tests/data.md#process-failures) for shutdown, login replacement and retry evidence.
