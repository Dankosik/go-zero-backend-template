# Developer workflow

[Overview](../../README.md) · [Contract tools](../../dev/README.md) · [Local dependencies](../../deploy/README.md)

## Use a pattern in a product

Start with the [first request](../../README.md#first-request). Standalone accepts `POST /v1/double`. Its [entry point](../../services/standalone/cmd/standalone/main.go) loads local settings, constructs the service context and mounts the routes. The [handler](../../services/standalone/internal/handler/doublehandler.go) checks the request envelope. The [logic](../../services/standalone/internal/logic/doublelogic.go) checks the value and computes the result. Copy [web](../../internal/platform/web/) for HTTP handling, [local](../../internal/platform/local/) for settings and [endpoint](../../internal/platform/endpoint/) for address validation.

### Take the HTTP operation

Use Go 1.27.5 and a new directory outside the starter. From the starter root, take the contract, editable source, tests, local settings and license. Use the pinned goctl once to get bindings with the new module's imports.

```sh
export GOWORK=off
scratch=$(mktemp -d)
GOBIN="$scratch/bin" go -C dev/tools install -mod=readonly github.com/zeromicro/go-zero/tools/goctl
export PATH="$scratch/bin:$PATH"

product="$scratch/measure"
svc=services/standalone
mkdir -p "$product/api/http" "$product/internal/platform" "$product/$svc/internal/handler"
cp LICENSE "$product/"
cp api/http/standalone.api "$product/api/http/"
mkdir -p "$product/internal/platform/local"
cp internal/platform/local/*.go "$product/internal/platform/local/"
cp -R internal/platform/endpoint internal/platform/web "$product/internal/platform/"
cp -R "$svc/cmd" "$svc/etc" "$product/$svc/"
cp -R "$svc/internal/config" "$svc/internal/logic" "$svc/internal/svc" "$product/$svc/internal/"
cp "$svc/internal/handler/doublehandler.go" "$svc/internal/handler/operation_test.go" "$product/$svc/internal/handler/"
cd "$product"
go mod init example.org/measure
go mod edit -require=github.com/zeromicro/go-zero@v1.11.0 \
  -require=golang.org/x/net@v0.65.0 \
  -require=go.opentelemetry.io/otel@v1.48.0 -require=go.opentelemetry.io/otel/sdk@v1.48.0
```

In the copied Go files replace the import prefix `example.com/backend/` with `example.org/measure/`. For example, before the first generation, use your editor or run this once in the new module.

```sh
find services internal -name '*.go' -exec perl -pi -e 's!example\.com/backend/!example.org/measure/!g' {} +
```

### Generate the HTTP bindings

You can disconnect the starter now. Run from the product root with `GOWORK=off`. Give goctl its own temporary workspace and copy back only route registration and types. Repeat this block after editing the contract. Keep the application, configuration and tests under product control.

```sh
stage=$(mktemp -d)
cp go.mod api/http/standalone.api "$stage/"
(
  cd "$stage"
  mkdir -p services/standalone
  go work init .
  HOME="$PWD" GOWORK="$PWD/go.work" goctl api go --api standalone.api --dir services/standalone
)
dst=services/standalone/internal
mkdir -p "$dst/types"
cp "$stage/$dst/handler/routes.go" "$dst/handler/"
cp "$stage/$dst/types/types.go" "$dst/types/"
go mod tidy
go mod verify
```

The [independent copy](../../tests/foundation.md#protected-runtime) needed the starter's `x/net` version to pass the source vulnerability check. Verify the product's own resolved graph with `go list -m all` and `govulncheck ./...` after changing dependencies.

Keep `go.mod`, `go.sum` and both generated files. Check `go list -deps ./services/standalone/cmd/standalone` for the packages the command uses. A transitive gRPC dependency does not require a running peer. Standalone needs no store or broker. Omit test identities, credentials, policy exceptions and local module replacements. Other developers need only the product files, Go and access to module dependencies to build and run it.

### Change the rule and run it

Set `ListenOn` in `services/standalone/etc/standalone.yaml` to `127.0.0.1:9098`. In `services/standalone/internal/logic/doublelogic.go` change the condition to `if req.Value == nil || *req.Value < -100 {`. Keep this anonymous example on an isolated development machine.

```sh
export GOWORK=off
go test -count=1 ./...
go build ./...
go build -o "$scratch/standalone" ./services/standalone/cmd/standalone
"$scratch/standalone"
```

From another terminal try both sides of the new boundary and the original operation.

```sh
curl -i http://127.0.0.1:9098/readyz
for value in 5 -100 -101; do
  curl -i -H 'Content-Type: application/json' --data "{\"value\":$value}" http://127.0.0.1:9098/v1/double
done
```

Expect readiness 200, results 10 and −200, then a 400 problem for −101. Stop with Ctrl-C. Check for exit status zero and a closed listener. Add `Unexpected: true` to the YAML and start the same binary again. Expect a nonzero exit. Remove the extra field and confirm readiness returns.

To check the original assertion, temporarily multiply by three. Run `go test -count=1 ./services/standalone/internal/handler`. It must report 15 where it expected 10. Restore the multiplier, regenerate and run the test again. Keep a test of the product's own boundary too.

### Port a fix

Bring the relevant regression case into the product first. For example, an older decoder can accept two identical charset parameters. Copy the repeated charset case from [TestDecodeRejectsUnsupportedRepresentation](../../internal/platform/web/json_test.go) and run `go test -count=1 ./internal/platform/web -run '^TestDecodeRejectsUnsupportedRepresentation$'`. If the defect reproduces, bring over the matching [jsonMediaType check](../../internal/platform/web/json.go) and repeat the test. The example above already includes the fix.

Exercise the running product with `Content-Type: application/json; charset=utf-8; charset=utf-8` and valid JSON. Expect 415. Recheck the product rule and review the diff. This correction touches only the decoder and its test. Preserve product settings, credentials policy and applied SQL. For a stateful change also verify existing rows and the next caller's result in an isolated database. The product owner reviews and releases the change. See [source ownership](../decisions/003-distribution.md) and [backend handoff](../decisions/007-release.md).

The separate `local/recovery` package is for one-shot operations. Leave it out of an HTTP-only copy. When porting a routing change, use `TestAllowUsesCleanedPathAndAllRegisteredMethods` in the web package and repeat the mounted operation test.

### Take the protected operation

The [Invitations contract](../../api/invitations.md) adds a protected POST and a GET by ID. Start in the template with the pinned goctl on PATH and `GOWORK=off`. Run `go test -count=1 ./tests/adoption/invitations/...` to exercise the generated registration, including the 201 response. Run `just generate http` after a contract edit. The [binding test](../../tests/compatibility/test_bindings.py) deletes both outputs, regenerates twice and confirms that a missing handler prevents a build.

To try the same change independently, copy these sources and the license into a fresh module. This selection keeps the Bearer profile, Go rules and mounted tests with a synthetic create operation. It leaves out the repository's Docker harness. The ordinary tests require no database.

```sh
export GOWORK=off
product=$(mktemp -d)
src=tests/adoption/invitations/internal
dst=services/invitations/internal
mkdir -p "$product/api/http" "$product/$dst/handler" "$product/$dst/svc"
cp LICENSE go.mod go.sum "$product/"
cp tests/adoption/invitations.api "$product/api/http/"
for file in bearer invitation membership policy policy_test replay servicecontext; do
  cp "$src/svc/$file.go" "$product/$dst/svc/"
done
cp "$src/handler/invitations.go" "$src/handler/operation_test.go" "$product/$dst/handler/"
for pkg in web local endpoint identity idempotency postgres; do
  mkdir -p "$product/internal/platform/$pkg"
  cp internal/platform/"$pkg"/*.go "$product/internal/platform/$pkg/"
done
cd "$product"
find services internal -name '*.go' -exec perl -pi -e 's!example\.com/backend/tests/adoption/!example.org/team/services/!g; s!example\.com/backend/!example.org/team/!g' {} +
go mod edit -module=example.org/team
```

Follow [Generate the HTTP bindings](#generate-the-http-bindings) above, substituting `invitations` for `standalone` in that block. Run `go build ./...` and `go test -count=1 ./services/invitations/...` in the product. Confirm that `go.mod` has no local replacements and the generated imports use the new module. Keep the template scripts out of the product.

Submit `guest@outside.test` and `alex@example.test` as separate actions. Expect 403 and 201 respectively. Change the product's `CanInviteEmail` rule and its tests to permit a second domain. Keep the [shared web package](../../internal/platform/web/) and the HTTP input unchanged. Repeat the operation test after regenerating.

For a database-backed application, take the [SQL and grants](../../tests/adoption/testdata/authorization/services/invitations/migrations/) into the owner's migrations. Use [NewServiceContext](../../tests/adoption/invitations/internal/svc/bearer.go) with the server's validated byte limit, issuer trust, API token profile, fixed team UUID, primary pool and product create operation. Create the loopback server with `web.NewNoStore` and register the service once with `handler.RegisterHandlers(server.Routes, service)`. The generated routes already apply Bearer authentication. Do not mount an additional verifier. The example uses a loopback listener for tests. The browser sign-in example at `/v1/confirm` is separate.

Creation uses the smaller of the configured limit and 4,096 bytes. Verify the [readiness probes, transaction and replay handoff](../../tests/authorization.md) before enabling writes. Include the same checks in the product under its own database role. Rehearse a lost commit reply and a retry on another instance before promising automatic recovery.

### Persist invitations in PostgreSQL

The [independent build](../../tests/integration/invitations_product_test.go) takes the committed bindings and needs no generator. Start with a fresh directory, or add the missing files to the HTTP copy above. Keep your own handler edits.

| From this repository | In the product |
| --- | --- |
| [Invitations](../../tests/adoption/invitations/) | Take `migrations/`, `verify.sql`, `internal/app`, `internal/types` and the [selected handler and service files](../../tests/integration/invitations_product_test.go) under `services/invitations/`. The release test has its own verifier and needs no Bearer adapter, RPC or Docker test helpers. Keep the [test command and settings](../../tests/adoption/invitations/testdata/fixture/) in `testdata/fixture/` there for the rehearsal only. |
| [Platform](../../internal/platform/) | Take the top-level Go files and tests from `endpoint`, `local`, `web`, `idempotency` and `postgres` into the corresponding `internal/platform/` directories. |
| [Goose command](../../dev/migrate/) | Take `main.go`, `history.go`, `manifest.go` and `main_test.go` into `dev/migrate/`. Keep `dev/internal/profile/profile.go`, `dev/migrations.py` and `deploy/postgres.sql` at their original paths. The API-only selection uses the default `app` role. |
| Build inputs | Keep the license. Start with the pinned module versions in `go.mod` and `go.sum`, set your own module path and tidy the selected dependencies. The [fixture Dockerfile](../../tests/adoption/testdata/messaging/Dockerfile) expects the pinned runtime build context and a prebuilt executable. |

Change the Go import prefixes as above, including the files in `dev/`. For a new copy with the two module files, run the following in the product directory.

```sh
export GOWORK=off GOENV=off GOTOOLCHAIN=local GOFLAGS=''
go mod edit -module=example.org/team
go mod tidy
go mod verify
go test -count=1 ./... ./services/invitations/testdata/fixture
bin=$(mktemp -d)
go build -o "$bin/api" ./services/invitations/testdata/fixture
go build -o "$bin/migrate" ./dev/migrate
```

Use the [release procedure](../operations/release.md#postgresql-artifacts) to build the actual Linux job. In the [rehearsal](../../tests/data.md#durable-invitations), the edited API rejects plus-addressing with 400 before applying the example.test recipient rule. Check the first committed row independently, then GET it after replacing the API and restarting the database with its original volume.

For your own command, pass a bounded startup context, settings, a real verifier and `app.Access{Auth: middleware, Authorize: authorize}` to [app.Run](../../tests/adoption/invitations/internal/app/server.go). Run checks the budgets before opening PostgreSQL and wires the handlers to the pool. Replace the disposable credential reader. The verifier authenticates the request before the route handles input. The operation reads within the authorized tenant and principal. Review these predicates and constraints against the product policy. Do not copy the synthetic identity or enable automatic retries. [P1.7](../roadmap.md#p1-create-a-protected-resource) owns durable intent comparison, replay and retention.

For a second service, keep [the deadline and acquisition helpers](../../internal/platform/postgres/README.md#use-an-application-login) unchanged. Choose the read, write and commit budgets, supply the SQL and permissions, and decide what the caller may do on failure. [Invitations](../../tests/adoption/invitations/internal/svc/postgres.go) inserts one row. [Notes](../../tests/adoption/testdata/notes/services/notes/cmd/notes/rename.go) can return a stored revision without another commit.

## Work in this checkout

Standalone and [Quotes with Rates](../../README.md#call-a-peer) use committed bindings and need no running infrastructure. Run `just --list` for the available recipes.

## Set up the tools

From the repository root, review the [tool pins](../../dev/README.md) and activate the versions in [mise.toml](../../mise.toml). Use the full `mise install --locked` for offline link checks and release verification.

```sh
mise trust
mise install --locked go just protoc buf
export PATH="$(mise bin-paths go just protoc buf | paste -sd: -):$PATH"
just tools
just check
```

Keep private proxy settings in the process environment. If unrelated global mise tools interfere, set `MISE_CONFIG_DIR` to an empty directory and `MISE_CEILING_PATHS` to the absolute path of the project’s parent before installing. Avoid concurrent generation in one checkout.

## Add an HTTP operation

In [standalone.api](../../api/http/standalone.api), add these lines inside the service block.

```text
    @handler Triple
    post /v1/triple (DoubleRequest) returns (DoubleResponse)
```

Run `just generate http` and inspect the route. Write `TripleHandler` alongside `DoubleHandler` and call your own logic. Reuse the envelope checks and problem response. Require the value, widen to int64 before multiplication and test signed values, zero, boundaries and missing input. Run `just test standalone`, regenerate and inspect the diff. Start `just run standalone`. These requests should return 15 and a 400 problem respectively.

```sh
curl -i -H 'Content-Type: application/json' --data '{"value":5}' http://127.0.0.1:8082/v1/triple
curl -i -H 'Content-Type: application/json' --data '{"value":1,"value":2}' http://127.0.0.1:8082/v1/triple
```

## Add a unary operation

In a single process, pass a Go lookup function directly to the [operation](../../services/quotes/internal/logic/quotelogic.go). For a separate service, give the caller a typed field under `Peers`. In [Quotes](../../services/quotes/etc/quotes.yaml), `Peers.Rates.Target` matches the [Rates listener](../../services/rates/etc/rates.yaml) and `Peers.Rates.TimeoutMillis` limits each call. The [service context](../../services/quotes/internal/svc/servicecontext.go) owns the connection and shares its typed client across requests. The free path makes no RPC. A paid quote still needs Rates when the amount is zero.

For two independent lookups, follow the [source adoption exercise](../../tests/adoption/testdata/messaging/clients/README.md). Reuse [peer.Connect or ConnectTLS and WithReserve](../../internal/platform/peer/client.go) for dialing, identity checks and one shared completion reserve. Supply typed stubs and validate each business reply in the [adapter](../../tests/adoption/testdata/messaging/clients/services/calculations/cmd/calculations/clients.go). Keep mandatory versus optional answers in the [operation](../../tests/adoption/testdata/messaging/clients/services/calculations/internal/logic/calculation.go). The [process test](../../tests/adoption/testdata/messaging/clients/services/calculations/cmd/calculations/process_test.go) shows why the same Catalog outage can give a safe preview and a refused final calculation.

Edit [rates.proto](../../api/proto/rates/v1/rates.proto). Run `just generate`, inspect the generated dispatch and implement the requested method. Follow [GetRate](../../services/rates/internal/logic/getratelogic.go) for input validation and explicit output. Update the [caller](../../services/quotes/internal/clients/rates.go) with the request context and response checks. Keep methods required by older callers. Run `just schema` and `just foundation`. After committing, compare to a prior revision with `just contracts "$BASE_SHA"`. For releases also exercise real mixed-version calls.

## Add storage or messaging

Choose the owner of the data. Add a migration for a schema change and preserve every applied file. Follow the [PostgreSQL procedure](../../internal/platform/postgres/README.md) before starting writers. Test the transaction, retries and shutdown with real dependencies. A neighboring API should still build and run with the stores stopped.

For work that must survive a restart, follow the [Messaging examples](../architecture/messaging/product.md). Keep a recovery path for every accepted obligation. [Check outstanding work](../architecture/messaging/product.md#retire-a-process) before retiring a process.

## Verify a change

Start with the closest package test or `just test quotes`. Use `just list-targets --json` for command IDs. `just build S` and `just run S` select the primary command S/S. For another role use its full ID. Run `just check` for ordinary checks and `just foundation` for race and [subprocess coverage](../../tests/foundation.md). For disposable store and broker checks use the [Data](../../tests/data.md) and [Messaging](../../tests/messaging.md) procedures.

On a clean committed checkout with full history use a distinct full baseline commit. To reproduce a GitHub pull request use its exact merge SHA as HEAD and the event's base SHA. Run `just verify-change "$BASE_SHA"` for affected phases or `just pr "$BASE_SHA"` for the complete gate. See the [CI policy](../../.github/workflows/README.md), [recovery instructions](../../tests/repository.md) and [candidate guide](../operations/release.md).
