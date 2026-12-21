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

An administrator sends `POST /v1/invitations` and opens the returned ID at `GET /v1/invitations/:id`. See the [client contract](../../api/invitations.md). The [browser example](../../tests/adoption/testdata/invitations/README.md) handles a different action, `POST /v1/confirm`.

* **Change the HTTP contract or recipient rule.** The copy below builds packages and [mounted tests](../../tests/adoption/invitations/internal/handler/operation_test.go) with synthetic access and storage. It includes the Bearer adapter but has no executable.
* **Run HTTPS and check persistence.** Start with the [PostgreSQL selection](#persist-invitations-in-postgresql) instead. It builds a test command with a file identity and a separate migration tool. The [restart check](../../tests/data.md#durable-invitations) requires Docker.
* **Check current rights and replay.** See the [Bearer checks](../../tests/authorization.md) for a loopback HTTP server, test issuer and test writer. The database cases require Docker. Read [what remains to connect](#add-current-access-checks) before choosing a product schema.

Both copies below build and run their ordinary tests without Docker. Start at the template root with Go 1.27.5 and the [pinned goctl](#take-the-http-operation) on PATH for generation. After a contract edit in the template run `just generate http` and `go test -count=1 ./tests/adoption/invitations/...`.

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

Follow [Generate the HTTP bindings](#generate-the-http-bindings) above, substituting `invitations` for `standalone` in that block. Run `go build ./...` and `go test -count=1 ./...` in the product. Confirm that `go.mod` has no local replacements and the generated imports use the new module. Keep the template scripts out of the product.

In the mounted tests exercise an outside address and `alex@example.test` as separate actions. Expect 403 and 201 respectively. Change the product's `CanInviteEmail` rule and its tests to permit a second domain. Keep the [shared web package](../../internal/platform/web/) and the HTTP input unchanged. Repeat the operation test after regenerating.

### Persist invitations in PostgreSQL

Start in an empty directory. Follow [copyInvitations](../../tests/integration/invitations_product_test.go) for the exact selection. It uses committed bindings. For later contract edits take [invitations.api](../../tests/adoption/invitations.api) into `api/http/` and [regenerate](#generate-the-http-bindings) with `invitations` in place of `standalone`.

| From this repository | In the product |
| --- | --- |
| [Invitations](../../tests/adoption/invitations/) | Under `services/invitations/` take `migrations/*.sql`, `verify.sql` and the following files from `internal/`, preserving that directory. Take `app/*.go`, `handler/{invitations,operation_test}.go`, generated `handler/routes.go` and `types/types.go`, and `svc/{servicecontext,policy,policy_test,postgres,postgres_test,diagnostics}.go`. |
| [Platform](../../internal/platform/) | Take the top-level Go files and tests from `endpoint`, `local`, `web`, `idempotency` and `postgres` into the corresponding `internal/platform/` directories. |
| [Goose command](../../dev/migrate/) | Take `main.go`, `history.go`, `manifest.go` and `main_test.go` into `dev/migrate/`. Keep `dev/internal/profile/profile.go`, `dev/migrations.py` and `deploy/postgres.sql` at their original paths. The API-only selection uses the default `app` role. |
| New module | Copy `LICENSE`, `go.mod` and `go.sum` to the product root. Preserve any existing product module and its dependency choices when porting individual files. |
| Rehearsal only | Copy [testdata/fixture](../../tests/adoption/invitations/testdata/fixture/) under `services/invitations/` for the disposable main, tests and YAML. Its `TokenFile` supplies synthetic identities. The [fixture Dockerfile](../../tests/adoption/testdata/messaging/Dockerfile) needs a prebuilt executable and a pinned runtime build context. Leave the database harness, test issuer and [Rates RPC example](../../tests/adoption/invitations/internal/rpc/server.go) in the template. |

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

For a second service, keep [the deadline and acquisition helpers](../../internal/platform/postgres/README.md#use-an-application-login) unchanged. Choose the read, write and commit budgets, supply the SQL and permissions, and decide what the caller may do on failure. [Invitations](../../tests/adoption/invitations/internal/svc/postgres.go) inserts one row. [Notes](../../tests/adoption/testdata/notes/services/notes/cmd/notes/rename.go) can return a stored revision without another commit.

### Add current access checks

The [release writer and reader](../../tests/adoption/invitations/internal/svc/postgres.go) use `app.invitation` with text tenant and principal IDs. The unique key prevents a second insert but saves no reply. [NewServiceContext](../../tests/adoption/invitations/internal/svc/bearer.go) accepts a create function and installs a [reader](../../tests/adoption/invitations/internal/svc/invitation.go) for `app.invitations` with UUID team and account IDs. Passing `Invitations.Create` can therefore produce 201 followed by 404 for the same author when both tables exist.

The [release](../../tests/adoption/invitations/migrations/) and [authorization](../../tests/adoption/testdata/authorization/services/invitations/migrations/) histories each start at version 1. Choose one actor model and table. Adapt queries, grants and verification SQL together, preserving applied migrations. Follow the [write handoff](../../tests/authorization.md#handoff-to-the-write-owner) to check membership and save the decision and invitation in one transaction. Keep automatic retries off until the product recovers a lost reply on another instance and denies replay after revocation. Compare [Booking](../../tests/adoption/testdata/booking/internal/handler/reservations.go) for a different access rule.

To compile the adapter in a PostgreSQL copy that already ran `go mod tidy`, add top-level `internal/platform/identity/*.go` including tests, and `svc/{bearer,invitation,membership,replay}.go` from Invitations. Rewrite imports in those files as above. Compare the selected modules with [the template pins](../../go.mod). Tidying before adding identity can leave JWT v5.3.1, which lacks `HeaderKeyID` and `HeaderType` used by the tests. In the disposable copy restore the two requirements below. In an existing product review its constraints first and keep compatible newer requirements.

```sh
export GOWORK=off
go mod edit -require=github.com/golang-jwt/jwt/v5@v5.4.0 -require=github.com/MicahParks/jwkset@v0.11.4
go mod tidy
go list -m github.com/golang-jwt/jwt/v5 github.com/MicahParks/jwkset
go mod verify
go test -count=1 ./internal/platform/identity
go test -count=1 ./services/invitations/...
```

Adding these files leaves the test command on its file identity. [app.Run](../../tests/adoption/invitations/internal/app/server.go) receives a `web.Verifier` and access callbacks before it opens the serving pool. It registers the routes once and closes the pool after drain. The loopback example passes the pool, issuer trust, token profile, fixed team UUID, body limit and create operation to `NewServiceContext`. Its generated routes apply Bearer as `rest.Middleware`.

The product still needs one HTTPS startup path. Have the application own trust and one serving pool through shutdown, authenticate once before dispatch, and pass the verified caller to authorization. Register the handlers once and check readiness under the serving login. Stacking the two verifiers would authenticate twice.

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
