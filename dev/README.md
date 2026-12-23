# Generation and tooling

[Set up the tools](../docs/development/README.md#set-up-the-tools) · [Test plan](../tests/README.md) · [Workflow scope](../.github/workflows/README.md)

Build and test committed bindings directly with `go build ./...` and `go test -count=1 ./...`. An independent product can [regenerate its bindings](../docs/development/README.md#generate-the-http-bindings) without these repository scripts.

## Installed foundation

[go.mod](../go.mod) selects the Go and application dependencies. [mise.toml](../mise.toml) and [mise.lock](../mise.lock) pin the external tools, including Squawk, sqruff, NATS Server, NATS CLI, shfmt, taplo, editorconfig-checker, rumdl and typos. [The tools module](tools/go.mod) pins goctl, the two Protobuf plugins and govulncheck independently of the application. `just tools` runs [tools.sh](tools.sh) to install them under `.tools/bin` (or `TOOLS_BIN` when set). `just tools check` installs only the Docker-free check tools (goctl and the Protobuf plugins). Just prepends that directory to PATH. For direct commands, export its absolute path before changing directories.

### Mapping goctl to this repository

[generate.py](generate.py) discovers contracts under [examples](../examples/). It runs goctl in a temporary workspace so input formatting, backup files, placeholder implementations and workspace edits stay there.

| Input | Output to keep |
| --- | --- |
| One `.api` in the owning directory | goctl writes `internal/handler/routes.go` and `internal/types/types.go` for that operation group |
| [Rates](../examples/rpc/api/proto/rates/v1/rates.proto) | goctl supplies [server dispatch](../examples/rpc/rates/internal/server/ratesserviceserver.go). Discard its intermediate protoc outputs. |
| Each example's `buf.gen.yaml` and schema tree | Buf generates shared [RPC bindings](../examples/rpc/gen/) and typed events for [Orders](../examples/messaging/buf.gen.yaml) and [Invitations](../examples/invitations/events/buf.gen.yaml). |

Use `just generate http` for HTTP only or `just generate` for all outputs. `python3 -IB dev/generate.py check` compares without writing. Run `buf lint` at the repository root. Products own compatibility with deployed consumers and retained messages.

## File ownership

* **Contract authors** edit the specification and regenerate. Review the diff, repeat generation and confirm that the second pass changes nothing. Resolve stale or unexpected files deliberately.
* **Application authors** write commands, handlers, logic, settings, SQL, authorization, worker registrations and operation tests. Exercise generated routes with the real handler after a contract change.
* **Repository maintainers** check [import boundaries](check_boundaries.go), [YAML and JSON configs](checkconfigs/main.go), [migration and SQL sources](check_migrations.py), [test results](check_no_skip.py) and a [representative image](smoke_image.sh). See the [justfile](../justfile) for the exact commands.

## Updating the Go tools

List the tool packages with `go -C dev/tools list tool`. For a reviewed upgrade run `go -C dev/tools get -tool PACKAGE@VERSION` and `go -C dev/tools mod tidy`. Review the selected versions and sums. Run `just tools`, inspect `go version -m .tools/bin/goctl` and the plugin builds, regenerate, then run `just check`. A Go directive change can affect linked dependencies even when the tool versions stay fixed.
