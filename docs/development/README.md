# Developer workflow

[First request](../../README.md#first-request) · [Examples](../../examples/README.md) · [Distribution](../decisions/003-distribution.md) · [Trust setup](trust.md) · [Tool ownership](../../dev/README.md) · [Contributing](contributing.md)

## Use a pattern in a product

Choose a variant and [`internal/platform`](../../internal/platform/README.md) scope ([ADR 003](../decisions/003-distribution.md)):

| Variant | Capabilities | Next step after common copy |
| --- | --- | --- |
| [Standalone](#take-the-http-operation) | Anonymous loopback HTTP (no DB/peer/broker) | Standalone → [Generate](#generate-the-http-bindings) |
| [Invitations base](#take-the-protected-operation) | Authenticated HTTPS + PostgreSQL write/replay | Base → [Generate](#generate-the-http-bindings) |
| [Invitations + Jobs](#add-a-local-job) | Protected write + local River/Resend mail | Base → Jobs → [Extension](#use-the-selected-extension) |
| [Invitations + Events](#record-an-event-for-another-service) | Protected write + Outbox (+ optional split mail service) | Base → Events → [Extension](#use-the-selected-extension) |
| [Display cache](#add-an-optional-display-cache) | Optional Valkey cache-aside beside PostgreSQL | Add to any product serving a public delay-tolerant card |

* **Scope:** Take the recipe's minimal packages (+ portable tests), or run [Include the whole library](#include-the-whole-library) before rewriting imports so services share one copy while starting only needed components. In existing products, reuse shared packages and [port fixes](#port-a-fix) without overwriting local edits or applied migrations.
* **Prereqs:** Bash, Perl, Go, and [pinned generators](#set-up-the-tools) on `PATH`. Run selected blocks in one shell from the template root:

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

Run [generation](#generate-the-http-bindings), start `go run ./examples/standalone/cmd/standalone` (pass `-f <path>` if moved out of `examples/standalone`), and repeat the [first request](../../README.md#first-request). Test customization by adding a lower bound in [`Double`](../../examples/standalone/internal/logic/doublelogic.go) (verify boundary and one below).

### Take the protected operation

[Invitations](../../examples/invitations/README.md) checks a Bearer token and current access before writing or replaying ([browser flow](../../examples/browser-confirm/) is separate). Copy the base below, then add **at most one** extension before generation.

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

Base API only: jump to [generation](#generate-the-http-bindings) (Goose stays in `migrate`; telemetry defaults off; starts without collector, broker, or browser session).

#### Add a local job

Copies [River mail](../../examples/invitations/jobs/) + [worker](../../examples/invitations/jobs/cmd/worker/) wired to [resendworker](../../internal/platform/mail/resendworker/) (dedicated PostgreSQL login, [Resend client](../../internal/platform/mail/README.md); product owns recipient policy, templates, provider settings):

```bash
role=$svc/jobs
cp -R "$role" "$dst/"
cp -R "$p"/{jobs,mail,providerhttp,recovery} "$product/$p/"
```

Continue to [Use the selected extension](#use-the-selected-extension).

#### Record an event for another service

Copies the [producer](../../examples/invitations/events/) (immutable publication + River job; commits with JetStream offline). Deploy relay (`events/cmd/worker`) and consumers separately — e.g. [event-driven mail](../../examples/invitations/events/mail/README.md) with [`rpc/mailserver`](../../examples/invitations/rpc/mailserver/server.go) ([`TestInvitationEventMailAdoption`](../../tests/adoption/event_mail_adoption_test.go)); contracts in [Outbox](../../internal/platform/outbox/README.md) and [Inbox](../../internal/platform/inbox/README.md):

```bash
role=$svc/events
mkdir -p "$dst/events/cmd" "$product/$p"/{outbox,jobs}
cp -R "$role/cmd"/{api,migrate} "$dst/events/cmd/"
cp -R "$role"/{api,contract,producer,migrations,verify.sql,buf.gen.yaml} "$dst/events/"
cp -R "$p/event" "$product/$p/"
cp -R "$p/outbox/record" "$product/$p/outbox/"
cp -R "$p/jobs"/{enqueue,migrate} "$product/$p/jobs/"
```

Optional [split mail service](../../examples/invitations/events/mail/README.md) (Invitations hosts mail source; subscriber/worker own a separate DB; reuses `jobs/prepare` templates) — add before generation:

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

Adds Valkey cache-aside ([display cache](../../internal/platform/redis/display/README.md), [Notes wiring](../../examples/notes/internal/notes/display.go)). Keep `Postgres.MaxConns >= 2`, `MaxInFlight < Postgres.MaxConns`, and post-commit invalidation; omit `examples/notes/integration` and `tests/fixtures/`:

```bash
mkdir -p "$product/deploy"
cp -R "$p"/{redis,secretfile,tlsroots} "$product/$p/"
cp deploy/valkey.conf "$product/deploy/"
```

#### Use the selected extension

Keep base and extension directories intact; run the migrator from `examples/invitations` (applies both migration dirs in version order and runs both `verify.sql`). **Jobs and Events both supply version `00003` — pick one.** Proceed to [generation](#generate-the-http-bindings).

**Adding delivery later:** `go mod tidy` drops River from base-only copies (whole-library keeps it). If absent, run once after copying the extension and rewriting imports, before tidying (existing River users: check [`river.go`](../../internal/platform/jobs/migrate/river.go)):

```bash
go get github.com/riverqueue/river{,/riverdriver/riverpgxv5}@v0.51.2
```

Preserve applied SQL, provision the worker role, and inspect `--plan` before starting writers (existing invitations keep prior decisions; new producer affects new writes).

### Include the whole library

Optional: run once from the template root to copy all of `internal/platform` (including portable tests and reference SQL) under one product tree; skip for a subset. Contracts, configs, migrations, and competing `00003` extensions stay separate choices.

```bash
cp -R "$p/." "$product/$p/"
```

### Generate the HTTP bindings

Finish any [whole-library copy](#include-the-whole-library) first, then rewrite Go imports, `.proto` `go_package`, and `buf.gen.yaml` together:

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

Run from the product root after HTTP contract edits with `goctl` v1.11.0 on `PATH` (`name` = contract basename, `svc` = module-relative dir, e.g. `name=appointments`, `svc=services/appointments`, or `svc=.` at root). Physical-path staging with isolated `HOME`/`TMPDIR` keeps backups out of the repo and avoids symlink/module mismatches:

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

Review generated files, keep them with `go.mod`/`go.sum`, drop local `replace` directives, and verify (in this template checkout, use [Just](../../dev/README.md#mapping-goctl-to-this-repository)):

```bash
go mod tidy
go mod verify
go test -mod=readonly -count=1 ./...
go build -mod=readonly ./...
```

* **Adoption tests:** [`library_adoption_test.go`](../../tests/adoption/library_adoption_test.go) (whole vs selected), [`invitations_adoption_test.go`](../../tests/adoption/invitations_adoption_test.go), and [`payment_adoption_test.go`](../../examples/payments/integration/payment_adoption_test.go) check modules, binaries, and nested `go test -json` via [`modules.go`](../../tests/fixtures/adoptiontest/modules.go) and [`events.go`](../../tests/fixtures/adoptiontest/events.go) (keep in template tests).
* **Binary audit:** Whole-library `go mod tidy` pulls extra packages; inspect actual deps via `go list -deps` and `go version -m` (Standalone needs no DB/broker).

### Run and verify the API

Build selected Invitations binaries (run all three migrators from `$svc`; confirm via `go version -m` that only `migrate` links Goose, no API links NATS, and base excludes River + browser OAuth):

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

1. **DB & worker:** Provision/migrate via [`deploy/postgres.sql`](../../deploy/postgres.sql), [trust setup](trust.md), and [migrate](../../internal/platform/postgres/migrate/README.md) before [granting runtime `CONNECT`](../operations/release.md#postgresql-artifacts). For Jobs, configure [`worker.yaml`](../../examples/invitations/jobs/cmd/worker/worker.yaml), start `"$bin/worker" -f "$role/cmd/worker/worker.yaml"` before the API, confirm completed River job + `accepted`/`cancelled` in `app.mail_deliveries`, and drain with `TERM`.
2. **API:** Configure [`invitations.yaml`](../../examples/invitations/cmd/api/invitations.yaml) (HTTPS pair, issuer/CA, client ID, audience, team UUID, DB), seed `app.invitation_accounts` and `app.team_members`, and run `"$bin/api" -f "$svc/cmd/api/invitations.yaml"`.
3. **Contract:** Per [Invitations contract](../contracts/invitations.md), verify `401` unauth, `403` forbidden, `201` write; restart, read ID, retry original key (`1` row, replayed `201`, `422` different permitted email, denial after revocation); verify obligations separately.
4. **Customize:** Edit [`email.go`](../../examples/invitations/internal/svc/email.go) (e.g. allow only `+invite` plus-addressing + optional source field), add tests, and regenerate; omit template fixtures/fault injection ([`tests/fixtures/`](../../tests/fixtures/)).
5. **Containers:** Copy [`build/Dockerfile`](../../build/Dockerfile) and [`.dockerignore`](../../.dockerignore) per [`build/README.md`](../../build/README.md) (explicit args; migrators mount `migrations/` + `verify.sql` at `-w /work`, no `-f`).

### Port a fix

* **Same product:** Fix the shared package once, test callers, rebuild binaries.
* **Separate product:** Reproduce first, port fix + regression test only, retain local rules/config ([`library_adoption_test.go`](../../tests/adoption/library_adoption_test.go) RED-to-GREEN). Example: duplicate `charset` in [`web/json_test.go`](../../internal/platform/web/json_test.go) / [`web/json.go`](../../internal/platform/web/json.go) → `415` on duplicate, valid on single charset.
* **Database:** Preserve applied versions, names, and bytes; test populated data and pending work with old + new binaries. [`00002_authorization.sql`](../../examples/invitations/migrations/00002_authorization.sql) rejects populated legacy tables (reconcile text identities/obligations before UUID writers). If older binaries cannot read new decisions, stop writes and [repair forward](../operations/release.md#rollback-and-repair).

## Work in this checkout

### Set up the tools

Needs trusted checkout, Bash, Git, `curl`, Python 3.11+, and a C compiler for `-race` ([`mise.toml`](../../mise.toml), [`dev/README.md`](../../dev/README.md)). With `mise` active:

```bash
mise trust
mise install --locked
just tools
export PATH="$PWD/.tools/bin:$PATH"
```

Use `just tools check` to skip `govulncheck`, or share `TOOLS_BIN` across matching worktrees ([Contributing](contributing.md#branches-and-parallel-agents)).

### Add an HTTP operation

Add inside [`standalone.api`](../../examples/standalone/standalone.api) and run `just generate http`:

```text
    @handler Triple
    post /v1/triple (DoubleRequest) returns (DoubleResponse)
```

Implement `TripleHandler` beside [`DoubleHandler`](../../examples/standalone/internal/handler/doublehandler.go) (reuse envelope/problem helpers, require value, widen to `int64` before multiplying; test signed/zero/boundaries/missing — [`operation_test.go`](../../examples/standalone/internal/handler/operation_test.go) expects `15` for `5`, `400` on duplicate keys).

### Add a unary operation

Edit [`rates.proto`](../../examples/rpc/api/proto/rates/v1/rates.proto), run `just generate`, implement the server method, update [`clients/rates.go`](../../examples/rpc/quotes/internal/clients/rates.go) (context + response checks), follow [RPC](../../examples/rpc/README.md) (deadlines, required/optional replies, connection ownership), and test mixed-version calls.

### Add storage or messaging

Assign data owner, apply [PostgreSQL](../../internal/platform/postgres/README.md) before starting writers, and test tx/retries/shutdown against real deps. For restart-durable work follow [Messaging](../architecture/messaging/README.md) and [check outstanding work](../architecture/messaging/operations.md#retire-a-process) before retiring a process.

### Verify a change

Run closest package tests first, check generation via `python3 -IB dev/generate.py check`, run `just check` (Docker-free) and `just test-integration` (disposable deps). Scope: [test ownership](../../tests/README.md#test-ownership), [workflows](../../.github/workflows/README.md).
