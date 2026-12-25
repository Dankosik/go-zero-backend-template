# Generation and tooling

[Set up the tools](../docs/development/README.md#set-up-the-tools) · [Test plan](../tests/README.md) · [Workflow scope](../.github/workflows/README.md)

Build and test committed bindings directly via `go build ./...` and `go test -count=1 ./...`. Products can [regenerate HTTP bindings](../docs/development/README.md#generate-the-http-bindings) without these scripts.

## Installed foundation

* [`go.mod`](../go.mod): Go version and app deps.
* [`mise.toml`](../mise.toml) + [`mise.lock`](../mise.lock): external tools (`Squawk`, `sqruff`, `NATS Server`, `NATS CLI`, `shfmt`, `taplo`, `editorconfig-checker`, `rumdl`, `typos`).
* [`dev/tools/go.mod`](tools/go.mod): `goctl`, both Protobuf plugins, and `govulncheck` (isolated from app deps).

`just tools` runs [`tools.sh`](tools.sh) into `.tools/bin` (or `TOOLS_BIN`); `just tools check` installs only Docker-free check tools (`goctl`, Protobuf plugins). `just` prepends that dir to `PATH`—export its absolute path before `cd` for direct calls.

### Mapping goctl to this repository

[`generate.py`](generate.py) discovers contracts under [`examples/`](../examples/) and stages `goctl` in a temp workspace so formatting, backups, placeholders, and edits never leak.

| Input | Kept output |
| --- | --- |
| One `.api` per owning dir | `internal/handler/routes.go`, `internal/types/types.go` |
| [Rates](../examples/rpc/api/proto/rates/v1/rates.proto) | [Server dispatch](../examples/rpc/rates/internal/server/ratesserviceserver.go); discard intermediate `protoc` files |
| Each `buf.gen.yaml` + schema tree | Buf [RPC bindings](../examples/rpc/gen/) & typed events ([Orders](../examples/messaging/buf.gen.yaml), [Invitations](../examples/invitations/events/buf.gen.yaml)) |

Run `just generate http`, `just generate`, `python3 -IB dev/generate.py check` (diff-only), and `buf lint` at repo root. Products own consumer and retained-message compatibility.

## File ownership

* **Contract authors:** edit specs, regenerate, review diff, verify a clean second pass; resolve stale/unexpected files deliberately.
* **Application authors:** own commands, handlers, logic, settings, SQL, authorization, worker registrations, and operation tests; exercise generated routes with the real handler after contract changes.
* **Repository maintainers:** run [`check_boundaries.go`](check_boundaries.go) (imports, test build tags, `go.mod` module bans, and Go comment policy), [`checkconfigs/main.go`](checkconfigs/main.go) (YAML/JSON), [`check_migrations.py`](check_migrations.py) (migrations/SQL), [`check_no_skip.py`](check_no_skip.py) (test results and platform coverage), and [`smoke_image.sh`](smoke_image.sh) (images)—see [`justfile`](../justfile).

## Updating the Go tools

List: `go -C dev/tools list tool`. Upgrade: `go -C dev/tools get -tool PACKAGE@VERSION && go -C dev/tools mod tidy`, review versions/sums, run `just tools`, inspect `go version -m .tools/bin/goctl` and plugin binaries, regenerate, and run `just check`. Changing the `go` directive can alter linked deps even with fixed tool versions.
