# Developer workflow

[First request](../../README.md#first-request) · [Examples](../../examples/README.md) · [Tool ownership](../../dev/README.md) · [Contributing](contributing.md)

## Use a pattern in a product

Pick [Standalone](#take-the-http-operation) for anonymous loopback HTTP or [Invitations](#take-the-protected-operation) for a protected PostgreSQL write. Decide how much of [the library](../../internal/platform/README.md) the product will own. Both paths use the same [regeneration and build steps](#generate-the-http-bindings).

* **Selected packages.** Follow the recipe as written. It includes the dependencies of the chosen example. When adapting it, take the internal packages needed by both the operation and its portable tests.
* **Whole library.** Follow the same recipe and [include the rest of the library](#include-the-whole-library) before changing imports. Services share this copy. Each command still chooses which components to start.

These recipes create a fresh module. In an existing product, reuse its shared packages and [port the relevant changes](#port-a-fix) without overwriting local edits or applied migrations.

Use Bash with Perl, Go and the [pinned generators](#set-up-the-tools) on PATH. Start in the template root. Keep the same shell for the selected blocks. The following creates a fresh product outside the checkout. The license and module files preserve notices and initial dependency versions.

```bash
set -e
export GOWORK=off
product=$(mktemp -d)
p=internal/platform
mkdir -p "$product/$p" "$product/examples"
cp LICENSE go.mod go.sum "$product/"
cp -R "$p"/{endpoint,runtime,web} "$product/$p/"
printf 'Product directory: %s\n' "$product"
```

### Take the HTTP operation

```bash
name=standalone
svc=examples/$name
cp -R "$svc" "$product/examples/"
```

Continue with [generation](#generate-the-http-bindings). After the build, run `go run ./examples/standalone/cmd/standalone` in the product (or pass `-f <path>` explicitly if you move the service out of `examples/standalone`) and repeat the [first request](../../README.md#first-request). Add a lower bound in [Double](../../examples/standalone/internal/logic/doublelogic.go) and test the boundary and one value below it. The operation needs no database, peer or broker.

### Take the protected operation

The [Invitations API](../../examples/invitations/README.md) authenticates a Bearer token and checks current access before saving or replaying a decision. The [browser flow](../../examples/browser-confirm/) serves a separate operation. Start with the [common copy](#use-a-pattern-in-a-product), then take the following base. Add **at most one** extension before generation.

#### Persist invitations in PostgreSQL

```bash
name=invitations
svc=examples/$name
dst="$product/$svc"
mkdir -p "$dst" "$product/$p/identity" "$product/deploy"
cp -R "$p"/{postgres,idempotency,secretfile,telemetry,tlsroots} "$product/$p/"
cp -R "$p/identity/bearer" "$product/$p/identity/"
cp -R "$svc"/{cmd,internal,migrations,invitations.api,verify.sql} "$dst/"
cp deploy/postgres.sql "$product/deploy/"
role=$svc
```

For the base API, [go straight to generation](#generate-the-http-bindings). Goose belongs in the migration command. Telemetry stays disabled by default, and the API starts without a collector, broker or browser session.

#### Add a local job

Take the [River mail example](../../examples/invitations/jobs/) to record a durable mail obligation alongside the invitation. The copy includes a [worker command](../../examples/invitations/jobs/cmd/worker/) wired to the shared [local Resend worker](../../internal/platform/mail/resendworker/) with its own PostgreSQL login and [Resend HTTPS client](../../internal/platform/mail/README.md). The product chooses the recipient policy, templates and provider settings.

```bash
role=$svc/jobs
cp -R "$role" "$dst/"
cp -R "$p"/{jobs,mail,providerhttp,recovery} "$product/$p/"
```

Continue with [the selected extension](#use-the-selected-extension).

#### Record an event for another service

Take just the [producer side](../../examples/invitations/events/) to record an immutable publication and a River job. The API can commit while JetStream is offline. Deploy a relay (`events/cmd/worker`) and a consuming service separately — for example the [event-driven mail service](../../examples/invitations/events/mail/README.md) with [`rpc/mailserver`](../../examples/invitations/rpc/mailserver/server.go) (verified in [`TestInvitationEventMailAdoption`](../../tests/adoption/event_mail_adoption_test.go)). See [Outbox](../../internal/platform/outbox/README.md) and [Inbox](../../internal/platform/inbox/README.md) for the corresponding worker and acknowledgement contracts.

```bash
role=$svc/events
mkdir -p "$dst/events/cmd" "$product/$p"/{outbox,jobs}
cp -R "$role/cmd"/{api,migrate} "$dst/events/cmd/"
cp -R "$role"/{api,contract,producer,migrations,verify.sql,buf.gen.yaml} "$dst/events/"
cp -R "$p/event" "$product/$p/"
cp -R "$p/outbox/record" "$product/$p/outbox/"
cp -R "$p/jobs"/{enqueue,migrate} "$product/$p/jobs/"
```

To run the [separate mail service](../../examples/invitations/events/mail/README.md) as well, add these directories after the producer copy and before generation. The Invitations service hosts the mail source. The subscriber and mail worker own a different database. Copy just the preparation package from local Jobs to reuse the invitation templates.

```bash
mkdir -p "$dst/rpc" "$dst/jobs" "$product/$p/inbox"
cp -R "$role/cmd"/{worker,mail-source,publication-repair} "$dst/events/cmd/"
cp -R "$role"/{worker,mail,repair} "$dst/events/"
cp -R "$svc/rpc"/{api,mailserver,buf.gen.yaml} "$dst/rpc/"
cp -R "$svc/jobs/prepare" "$dst/jobs/"
cp -R "$p"/{peer,jetstream,mail,providerhttp,recovery} "$product/$p/"
cp -R "$p/jobs/." "$product/$p/jobs/"
cp -R "$p/inbox"/{consume,runner,reconcile,redrive} "$product/$p/inbox/"
cp -R "$p/outbox"/{relay,repair} "$product/$p/outbox/"
```

#### Add an optional display cache

Copy the Valkey client, display cache mechanism and server config into a product that serves a public, explicitly delay-tolerant card alongside its authoritative PostgreSQL paths. See [display cache-aside](../../internal/platform/redis/display/README.md) and [Notes](../../examples/notes/internal/notes/display.go) for wiring, pool reservation (`Postgres.MaxConns >= 2` with `MaxInFlight < Postgres.MaxConns`) and post-commit invalidation. Leave `examples/notes/integration` and `tests/fixtures/` outside the product.

```bash
mkdir -p "$product/deploy"
cp -R "$p"/{redis,secretfile,tlsroots} "$product/$p/"
cp deploy/valkey.conf "$product/deploy/"
```

#### Use the selected extension

Keep the base and extension directories intact. Run the selected migrator from `examples/invitations`. It reads both migration directories in version order and checks both `verify.sql` files. Jobs and Events each supply version 00003. Choose one. For a fresh product, continue to [generation](#generate-the-http-bindings).

**Adding delivery later.** With only the base packages, `go mod tidy` removes River. A full library copy retains it. If River is absent, run this once in the product module after copying the extension and rewriting imports, before the next tidy. If the product already uses River, review its versions against the [pinned migration plan](../../internal/platform/jobs/migrate/river.go).

```bash
go get github.com/riverqueue/river{,/riverdriver/riverpgxv5}@v0.51.2
```

Preserve applied SQL. Provision the worker role and check the new migration plan against the existing database before enabling either writer. Existing invitations retain their original decisions. Adding a producer affects new writes.

### Include the whole library

For a fresh product taking all of `internal/platform`, run this once from the template root after copying the example. Skip this step for a selected subset.

```bash
cp -R "$p/." "$product/$p/"
```

This copies the library, including its portable tests and reference SQL. Keep one copy under the product root and import it from the commands that need it. Choose application contracts, configuration, migration history and processes separately. For example, the two Invitations extensions still supply competing migration versions even when both sets of library packages are available.

### Generate the HTTP bindings

If you chose the [whole library](#include-the-whole-library), finish copying it before switching to the new module. The remaining steps use only the product, installed tools and module dependencies. Change the import prefix in Go files, Protobuf `go_package` options and Buf configurations together.

```bash
cd "$product"
go mod edit -module=example.org/acme
find examples internal \( -name '*.go' -o -name '*.proto' -o -name buf.gen.yaml \) \
  -exec perl -pi -e 's!example\.com/backend/!example.org/acme/!g' {} +
if test -d "$svc/events"; then
  (cd "$svc/events" && buf generate api/events)
fi
if test -f "$svc/rpc/buf.gen.yaml"; then
  (cd "$svc/rpc" && buf generate api/proto)
fi
```

#### Regenerate HTTP routes and types

Run this Bash block from the product module root after each HTTP contract edit with goctl v1.11.0 on PATH. The copy steps above set `name` and `svc`. For a new product, set them to the contract basename and module-relative service directory, for example `name=appointments` and `svc=services/appointments`. Use `svc=.` for a single contract at the module root.

The temporary workspace keeps goctl scaffolding and backups outside the product. Its physical path lets Go and goctl agree on the module through symlinks. Separate home and temp directories keep Go from ignoring the staged `go.mod`.

```bash
(
  set -eu
  : "${name:?set the contract name}" "${svc:?set the service directory}"
  [[ "$svc" != /* && "/$svc/" != */../* && "$name" != */* ]] || exit 1
  scratch=$(mktemp -d "${TMPDIR:-/tmp}/goctl.XXXXXXXX") || exit 1
  [[ -n "$scratch" ]] || exit 1
  trap 'rm -r -- "$scratch"' EXIT
  stage=$(cd -- "$scratch" && pwd -P) || exit 1
  mkdir -p "$stage/mod/$svc" "$stage/home" "$stage/tmp"
  cp "$svc/$name.api" "$stage/mod/$svc/"
  awk '/^(module|go) /' go.mod > "$stage/mod/go.mod"
  (
    cd "$stage/mod" || exit 1
    GOWORK=off go work init . || exit 1
    HOME="$stage/home" TMPDIR="$stage/tmp" GOWORK="$stage/mod/go.work" GOENV=off \
      goctl api go --api "$svc/$name.api" --dir "$svc"
  ) || exit 1
  generated="$stage/mod/$svc/internal"
  for file in "$generated/handler/routes.go" "$generated/types/types.go"; do
    [[ -f "$file" && -s "$file" ]] || exit 1
  done
  mkdir -p "$svc/internal"/{handler,types}
  cp "$generated/handler/routes.go" "$svc/internal/handler/"
  cp "$generated/types/types.go" "$svc/internal/types/"
)
```

After generation succeeds, review both files and verify the product.

```bash
go mod tidy
go mod verify
go test -mod=readonly -count=1 ./...
go build -mod=readonly ./...
```

Keep the generated files, `go.mod` and `go.sum`. Review the resolved dependencies and remove any local replacements. Use the same Buf command after changing an event. In the template checkout, [use Just](../../dev/README.md#mapping-goctl-to-this-repository) for regeneration.

The [paired Standalone adoption test](../../tests/adoption/library_adoption_test.go) verifies both adoption paths (whole `internal/platform` and selected packages with portable tests) side by side, alongside the [Invitations adoption test](../../tests/adoption/invitations_adoption_test.go) and [Payments standalone adoption test](../../examples/payments/integration/payment_adoption_test.go). Their [module](../../tests/fixtures/adoptiontest/modules.go) and [nested `go test -json`](../../tests/fixtures/adoptiontest/events.go) helpers check the resulting modules, binaries and exact executed tests. Keep these helpers in the template test suite.

With the whole library, `go mod tidy` accounts for packages and tests outside the chosen command. Review those dependencies as part of the product's maintenance cost. Inspect the command separately with `go list -deps` and the built binary with `go version -m`. For example, Standalone should still answer the [first request](../../README.md#first-request) without a database or broker.

### Run and verify the API

For Invitations, build the selected pair in the product module. Use the same service root for all three migration commands. Inspect the linked dependencies. Only the migration command should include Goose. No API needs the NATS client. The base pair also excludes River and browser OAuth.

```bash
bin=$(mktemp -d)
go build -o "$bin/api" "./$role/cmd/api"
go build -o "$bin/migrate" "./$role/cmd/migrate"
go version -m "$bin/api" "$bin/migrate"
(cd "$svc" && "$bin/migrate" --plan)
if [[ "$role" == "$svc/jobs" ]]; then
  go build -o "$bin/worker" "./$role/cmd/worker"
  go build -o "$bin/mail-recover" "./$role/cmd/mail-recover"
fi
```

1. Provision a disposable database with the [operator SQL](../../deploy/postgres.sql) and roles from the plan. Follow the [migration procedure](../../internal/platform/postgres/migrate/README.md) with the migration login and `$svc` as working directory. Check the history and grants before [allowing the runtime roles to connect](../operations/release.md#postgresql-artifacts).
   For Jobs, configure [worker.yaml](../../examples/invitations/jobs/cmd/worker/worker.yaml) with the worker credentials, pool budget and Resend endpoint settings. Start `"$bin/worker" -f "$role/cmd/worker/worker.yaml"` in its own process before enabling the API. After a successful request, verify a completed River job and the accepted or cancelled row in `app.mail_deliveries`. Send TERM to drain.
2. Fill in [invitations.yaml](../../examples/invitations/cmd/api/invitations.yaml) with the HTTPS key pair, issuer and CA, client ID, audience, team UUID and serving connection. Supply account mapping in `app.invitation_accounts` and current permissions in `app.team_members`. From the product root run `"$bin/api" -f "$svc/cmd/api/invitations.yaml"`.
3. Exercise the [client contract](../contracts/invitations.md). Expect 401 without a credential, 403 without permission and 201 for an authorized write. Restart, read the returned ID and retry with the original key. Check one invitation, a replayed 201, a 422 for a different permitted address and denial after revocation. Verify any selected obligation separately from its eventual effect.
4. Change the [recipient rule](../../examples/invitations/internal/svc/email.go), add positive and negative operation tests and regenerate. For example, restrict addresses with a plus sign to the `+invite` suffix and add an optional source field to the request. The template's [independent adoption test](../../tests/adoption/invitations_adoption_test.go) demonstrates the three builds. Keep its credentials, fault injection and [test fixtures](../../tests/fixtures/) outside the product.
5. When packaging containers for handoff, copy [`build/Dockerfile`](../../build/Dockerfile) and [`.dockerignore`](../../.dockerignore) into the product root and follow the [container build and launch recipes](../../build/README.md) (each command passes its own arguments explicitly; migrators mount `migrations/` and `verify.sql` at `-w /work` with no `-f` flag).

### Port a fix

Within one product, correct the shared package once, test the affected callers and rebuild the binaries that use it. For a separate product, bring over the fix and its regression test only where the same failure applies. The [paired Standalone adoption test](../../tests/adoption/library_adoption_test.go) exercises this workflow across two services in one product and a selective RED-to-GREEN port into a separate product module with independent business rules.

Reproduce the failure in the product first. For example, test a repeated charset parameter with [the web decoder cases](../../internal/platform/web/json_test.go). Port the matching [decoder](../../internal/platform/web/json.go) change and repeat the mounted request. Expect 415 for the duplicate and a valid response for a single supported charset. Retain the product's rules and configuration.

For a database change, preserve every applied version, name and byte. Test populated data and outstanding work with the old and new binaries. [Invitations migration 00002](../../examples/invitations/migrations/00002_authorization.sql) refuses a populated legacy table. Reconcile text identities and obligations before allowing UUID writers. If an older binary cannot read the new decisions, stop affected writes and [repair forward](../operations/release.md#rollback-and-repair).

## Work in this checkout

### Set up the tools

Review [mise.toml](../../mise.toml) and the [tool guide](../../dev/README.md). Use a trusted checkout, Bash, Git, curl, Python 3.11+ and a C compiler for race tests. With mise activated in the shell, run the following from the root.

```bash
mise trust
mise install --locked
just tools
export PATH="$PWD/.tools/bin:$PATH"
```

Use `just tools check` when you only need code generation without `govulncheck`, or point `TOOLS_BIN` to a shared tool directory across sibling worktrees with identical tool pins.

### Add an HTTP operation

In [standalone.api](../../examples/standalone/standalone.api) add a handler and route inside the service block, then run `just generate http`.

```text
    @handler Triple
    post /v1/triple (DoubleRequest) returns (DoubleResponse)
```

Implement `TripleHandler` alongside [DoubleHandler](../../examples/standalone/internal/handler/doublehandler.go). Reuse envelope checks and problem responses. Require the value, widen to int64 before multiplication and test signed values, zero, boundaries and missing input. The [operation test](../../examples/standalone/internal/handler/operation_test.go) should see 15 for 5 and a 400 problem for duplicate keys.

### Add a unary operation

For a separate service, edit [rates.proto](../../examples/rpc/api/proto/rates/v1/rates.proto). Run `just generate`, inspect the generated dispatch and implement the requested method. Update the [caller](../../examples/rpc/quotes/internal/clients/rates.go) with the request context and response checks. See [RPC](../../examples/rpc/README.md) for shared deadlines, required versus optional answers and connection ownership. Test actual mixed-version calls before a product rollout.

### Add storage or messaging

Choose the data owner. Apply the [PostgreSQL procedure](../../internal/platform/postgres/README.md) before starting writers. Check the transaction, retries and shutdown with real dependencies. For work that must survive a restart follow the [Messaging examples](../architecture/messaging/product.md). [Check outstanding work](../architecture/messaging/product.md#retire-a-process) before retiring a process.

### Verify a change

Run the closest package test first. Check regenerated outputs with `python3 -IB dev/generate.py check`. Use `just check` for the Docker-free suite and `just test-integration` for disposable dependencies. See [test ownership](../../tests/README.md#test-ownership) and [workflow scope](../../.github/workflows/README.md) for provider and image checks.
