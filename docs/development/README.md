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

An administrator sends `POST /v1/invitations` and opens the returned ID at `GET /v1/invitations/:id`. A permitted retry recovers the original 201 and `Location`. See the [client contract](../../api/invitations.md). The [browser example](../../tests/adoption/testdata/invitations/README.md) handles a different action, `POST /v1/confirm`.

* **Build an independent API.** Follow the [PostgreSQL selection](#persist-invitations-in-postgresql) for the HTTPS command with Bearer authentication, current permissions and saved decisions. The build and ordinary tests need no Docker. The [restart and recovery exercise](../../tests/data.md#durable-invitations) and [database authorization checks](../../tests/authorization.md) require Docker.
* **Change only HTTP behavior.** The [mounted tests](../../tests/adoption/invitations/internal/handler/operation_test.go) use synthetic access and storage. For just these packages take the contract, license, module files, handler and platform files below except `identity`, plus `svc/{servicecontext,policy,policy_test}.go`. Rewrite imports and regenerate as below, omitting `dev` from the import rewrite. Run `go test -count=1 ./...`. This selection has no command.

### Persist invitations in PostgreSQL

Start at the template root with Go 1.27.5 and the [pinned goctl](#take-the-http-operation) on PATH. These Bash commands take the [independent build's source files](../../tests/integration/invitations_product_test.go) into a fresh directory. For an existing module see [Update a PostgreSQL copy](#update-a-postgresql-copy).

```sh
export GOWORK=off
product=$(mktemp -d)
src=tests/adoption/invitations
dst="$product/services/invitations"
mkdir -p "$product/api/http" "$dst"/{cmd/api,internal/{app,handler,svc},migrations}
cp LICENSE go.mod go.sum "$product/"
cp "$src.api" "$product/api/http/"
cp "$src"/testdata/cmd/api/* "$dst/cmd/api/"
cp "$src"/internal/app/{server,server_test,postgres_test}.go "$dst/internal/app/"
cp "$src"/internal/handler/{invitations,operation_test}.go "$dst/internal/handler/"
cp "$src"/internal/svc/{servicecontext,policy,policy_test,postgres,postgres_test,diagnostics,bearer,invitation,membership,replay}.go "$dst/internal/svc/"
cp "$src"/migrations/*.sql "$dst/migrations/"
cp "$src/verify.sql" "$dst/"
for pkg in endpoint local web postgres idempotency identity; do
  mkdir -p "$product/internal/platform/$pkg"
  cp internal/platform/"$pkg"/*.go "$product/internal/platform/$pkg/"
done

mkdir -p "$product"/{dev/migrate,dev/internal/profile,deploy}
cp dev/migrate/{main,main_test,history,manifest}.go "$product/dev/migrate/"
cp dev/internal/profile/profile.go "$product/dev/internal/profile/"
cp dev/migrations.py "$product/dev/"
cp deploy/postgres.sql "$product/deploy/"
cd "$product"
find services internal dev -name '*.go' -exec perl -pi -e 's!example\.com/backend/tests/adoption/!example.org/team/services/!g; s!example\.com/backend/!example.org/team/!g' {} +
go mod edit -module=example.org/team
```

[Generate the HTTP bindings](#generate-the-http-bindings) with `invitations` in place of `standalone` throughout that block. It writes `internal/handler/routes.go` and `internal/types/types.go` under the service, then tidies and verifies the module. Repeat after changing `api/http/invitations.api`. In the template itself use `just generate http`.

```sh
go list -m github.com/golang-jwt/jwt/v5 github.com/MicahParks/jwkset
go test -count=1 ./internal/platform/identity
go test -mod=readonly -count=1 ./...
bin=$(mktemp -d)
go build -o "$bin/api" ./services/invitations/cmd/api
go build -o "$bin/migrate" ./dev/migrate
go version -m "$bin/api" "$bin/migrate"
```

Expect Goose only in the migrator. Neither binary needs River, NATS or the template module. Check `go.mod` for local replacements. The [test image](../../tests/adoption/testdata/messaging/Dockerfile) takes a prebuilt executable and a pinned runtime build context. Keep the test issuer, lifecycle and database harnesses, fault controls and [Rates RPC example](../../tests/adoption/invitations/internal/rpc/server.go) outside the product.

### Update a PostgreSQL copy

Preserve the product's module, settings, business edits and applied SQL. Compare the selected files above in a separate directory. Bring [invitations.api](../../tests/adoption/invitations.api) into `api/http/` if the old copy took only generated bindings.

Port the new `cmd/api`, app and service files, including `svc/{bearer,invitation,membership,replay}.go`, the [protected server](../../internal/platform/web/server.go) and top-level `internal/platform/identity/*.go` with tests. Use the product's import prefix. Retire the old `testdata/fixture` command and its `TokenFile` setting. Leave the issuer-dependent `app/lifecycle_test.go` in the template.

An earlier tidied PostgreSQL copy selected JWT v5.3.1, which lacks `HeaderKeyID` and `HeaderType` used by the tests. Compare the selected modules with [go.mod](../../go.mod). For that copy restore the following requirements before regeneration. Review existing constraints and retain compatible newer versions in your product.

```sh
export GOWORK=off
go mod edit -require=github.com/golang-jwt/jwt/v5@v5.4.0 -require=github.com/MicahParks/jwkset@v0.11.4
```

Repeat the [binding, module, test and build steps](#persist-invitations-in-postgresql). Include the new migration and `verify.sql` in the [release package](../operations/release.md#postgresql-artifacts).

The old release wrote text tenant and principal IDs to `app.invitation` and enforced uniqueness without a saved response. Pairing it with the separate UUID reader for `app.invitations` could produce 201 then 404. The two histories both began at version 1. Keep the release history. The [next migration](../../tests/adoption/invitations/migrations/00002_authorization.sql) refuses a populated legacy table. Stop writes and reconcile existing identities, keys and obligations with the owner before changing writers. Preserve data and [repair forward](../operations/release.md#rollback-and-repair) when older binaries cannot read the new decisions.

### Run and verify the API

1. Configure [invitations.yaml](../../tests/adoption/invitations/testdata/cmd/api/invitations.yaml) with the server certificate and key, trusted issuer and CA, client ID, audience, team UUID and PostgreSQL connection. Use the [separate migration login](../../internal/platform/postgres/README.md) to apply and verify the release before admitting `invitations_app`. Provision the issuer and subject mapping in `app.invitation_accounts` and active permissions in `app.team_members` through the product's account administration.
2. Run `"$bin/api" -f services/invitations/cmd/api/invitations.yaml`. [app.Run](../../tests/adoption/invitations/internal/app/server.go) owns issuer trust and one serving pool through drain. It installs Bearer authentication before dispatch and registers the generated routes once. [NewServiceContext](../../tests/adoption/invitations/internal/svc/bearer.go) uses the verified caller and checks current membership. Supply the product's access and recipient rules. Compare [Booking](../../tests/adoption/testdata/booking/internal/handler/reservations.go) for a different policy.
3. Exercise the [independent build](../../tests/data.md#durable-invitations) from the template. It changes the handler to reject plus-addressing before generation. Check 401 without a token and 400 for the rejected address. For an allowed request compare the returned ID and email with PostgreSQL after replacing the API and restarting the database on the original volume.
4. The [writer](../../tests/adoption/invitations/internal/svc/postgres.go) rechecks membership and saves the invitation and receipt on the same transaction. After a lost reply repeat the original key, account, team and exact email spelling. Check [access before intent comparison](../../tests/adoption/invitations/internal/svc/replay.go), denial after revocation and one saved decision. Define retention and verify recovery on another instance before enabling automatic retries.

The base API records no delivery obligation. When required, choose [local dispatch preparation](../../tests/adoption/invitations/testdata/jobs/README.md) or [publication to another service](../../tests/adoption/invitations/testdata/events/README.md). Follow the [independent producer copies](../../tests/integration/invitations_delivery_test.go) for the additional files, grants and verification query. Pass the selected enqueue function and its access query together to `app.Run`. The API checks grants at startup and on readiness. Only the winning transaction enqueues work. A 201 confirms the selected obligation was recorded. Verify the worker or subscriber effect separately.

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
