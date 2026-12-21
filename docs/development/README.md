# Developer workflow

[Overview](../../README.md) · [Contract tools](../../dev/README.md) · [Local dependencies](../../deploy/README.md)

## Use a pattern in a product

Start with the [first request](../../README.md#first-request). Standalone accepts `POST /v1/double`. Its [entry point](../../services/standalone/cmd/standalone/main.go) loads local settings, constructs the service context and mounts the routes. The [handler](../../services/standalone/internal/handler/doublehandler.go) checks the request envelope. The [logic](../../services/standalone/internal/logic/doublelogic.go) checks the value and computes the result. The only other local packages it needs are [web](../../internal/platform/web/) and [local](../../internal/platform/local/).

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
cp -R internal/platform/local internal/platform/web "$product/internal/platform/"
cp -R "$svc/cmd" "$svc/etc" "$product/$svc/"
cp -R "$svc/internal/config" "$svc/internal/logic" "$svc/internal/svc" "$product/$svc/internal/"
cp "$svc/internal/handler/doublehandler.go" "$svc/internal/handler/operation_test.go" "$product/$svc/internal/handler/"
cd "$product"
go mod init example.org/measure
go mod edit -require=github.com/zeromicro/go-zero@v1.11.0 \
  -require=go.opentelemetry.io/otel@v1.48.0 -require=go.opentelemetry.io/otel/sdk@v1.48.0
```

In the copied Go files replace the import prefix `example.com/backend/` with `example.org/measure/`. For example, before the first generation, use your editor or run this once in the new module.

```sh
find services internal -name '*.go' -exec perl -pi -e 's!example\.com/backend/!example.org/measure/!g' {} +
```

### Generate the HTTP bindings

Run from the product root. Give goctl a temporary workspace of its own. Copy only route registration and types back. Repeat this block after editing the contract. Keep the application, configuration and tests under product control.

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
```

Keep `go.mod`, `go.sum` and both generated files. Check `go list -deps ./services/standalone/cmd/standalone` for the packages the command uses. Transitive module requirements alone do not turn on a store or a broker. Omit test identities, credentials, policy exceptions and local module replacements. Other developers need only the product files, Go and access to module dependencies to build and run it.

### Change the rule and run it

Work from the product alone. Set `ListenOn` in `services/standalone/etc/standalone.yaml` to `127.0.0.1:9098`. In `services/standalone/internal/logic/doublelogic.go` change the condition to `if req.Value == nil || *req.Value < -100 {`. Keep this anonymous example on an isolated development machine.

```sh
export GOWORK=off
go test -count=1 ./...
go build ./...
go run ./services/standalone/cmd/standalone
```

From another terminal try both sides of the new boundary and the original operation.

```sh
curl -i http://127.0.0.1:9098/readyz
for value in 5 -100 -101; do
  curl -i -H 'Content-Type: application/json' --data "{\"value\":$value}" http://127.0.0.1:9098/v1/double
done
```

Expect readiness 200, results 10 and −200, then a 400 problem for −101. Stop with Ctrl-C. To check the original assertion, temporarily multiply by three. Run `go test -count=1 ./services/standalone/internal/handler`. It must report 15 where it expected 10. Restore the multiplier, regenerate and run the test again. Keep a test of the product's own boundary too.

### Port a fix

Bring the relevant regression case into the product first. For example, an older decoder can accept two identical charset parameters. Copy the repeated charset case from [TestDecodeRejectsUnsupportedRepresentation](../../internal/platform/web/json_test.go) and run `go test -count=1 ./internal/platform/web -run '^TestDecodeRejectsUnsupportedRepresentation$'`. If the defect reproduces, bring over the matching [jsonMediaType check](../../internal/platform/web/json.go) and repeat the test. The example above already includes the fix.

Exercise the running product with `Content-Type: application/json; charset=utf-8; charset=utf-8` and valid JSON. Expect 415. Recheck the product rule and review the diff. This correction touches only the decoder and its test. Preserve product settings, credentials policy and applied SQL. For a stateful change also verify existing rows and the next caller's result in an isolated database. The product owner reviews and releases the change. See [source ownership](../decisions/003-distribution.md) and [backend handoff](../decisions/007-release.md).

### Example with one HTTP operation

Take the [Standalone command](../../services/standalone/cmd/standalone/main.go), its service `internal` directory and local YAML, the [HTTP contract](../../api/http/standalone.api), the [web package](../../internal/platform/web) and [local server settings](../../internal/platform/local/config.go) with their tests. Keep the license. The separate `local/recovery` package is for one-shot operations. Use a new module path, update application imports and regenerate the contract bindings with the pinned goctl in a temporary directory with the same module layout. Bring back only `handler/routes.go` and `types/types.go`. Preserve the application handler and logic.

For goctl 1.11.0, give the temporary module its own workspace. From the temporary directory containing the product's `go.mod` and the copied contract, run the following in a subshell.

```sh
(
  export GOWORK="$PWD/go.work"
  go work init .
  mkdir -p services/standalone
  goctl api go --api api/http/standalone.api --dir services/standalone
)
```

Run `go mod tidy` and `go test -count=1 ./...` with workspace discovery disabled in the product. Change the multiplier to three and confirm [TestHTTPOperation](../../services/standalone/internal/handler/operation_test.go) reports 15 where it expected 10. Update the assertion for the new rule. Start the command with the product's own listener and confirm a duplicate `value` returns 400. To port a routing fix, run `TestAllowUsesCleanedPathAndAllRegisteredMethods` before and after the change in `internal/platform/web`. Check the operation again.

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

Edit [rates.proto](../../api/proto/rates/v1/rates.proto). Run `just generate`, inspect the generated dispatch and implement the requested method. Follow [GetRate](../../services/rates/internal/logic/getratelogic.go) for input validation and explicit output. Update the [caller](../../services/quotes/internal/clients/rates.go) with the request context and response checks. Keep methods required by older callers. Run `just schema` and `just foundation`. After committing, compare to a prior revision with `just contracts "$BASE_SHA"`. For releases also exercise real mixed-version calls.

## Add storage or messaging

Choose the owner of the data. Add a migration for a schema change and preserve every applied file. Follow the [PostgreSQL procedure](../../internal/platform/postgres/README.md) before starting writers. Test the transaction, retries and shutdown with real dependencies. A neighboring API should still build and run with the stores stopped.

For work that must survive a restart, follow the [Messaging examples](../architecture/messaging/product.md). Keep a recovery path for every accepted obligation. [Check outstanding work](../architecture/messaging/product.md#retire-a-process) before retiring a process.

## Verify a change

Start with the closest package test or `just test quotes`. Use `just list-targets --json` for command IDs. `just build S` and `just run S` select the primary command S/S. For another role use its full ID. Run `just check` for ordinary checks and `just foundation` for race and [subprocess coverage](../../tests/foundation.md). For disposable store and broker checks use the [Data](../../tests/data.md) and [Messaging](../../tests/messaging.md) procedures.

On a clean committed checkout with full history use a distinct full baseline commit. To reproduce a GitHub pull request use its exact merge SHA as HEAD and the event's base SHA. Run `just verify-change "$BASE_SHA"` for affected phases or `just pr "$BASE_SHA"` for the complete gate. See the [CI policy](../../.github/workflows/README.md), [recovery instructions](../../tests/repository.md) and [candidate guide](../operations/release.md).
