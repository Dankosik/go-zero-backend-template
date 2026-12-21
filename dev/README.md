# Generation and tooling

[Developer commands](../docs/development/README.md) · [Service layout](../docs/architecture/README.md) · [Source ownership](../docs/decisions/003-distribution.md)

This guide covers the tools installed in this checkout. Use standard [goctl API generation](https://go-zero.dev/reference/cli-guide/api/), [RPC generation](https://go-zero.dev/reference/cli-guide/rpc/), Buf and protoc for contract-derived code. The [roadmap](../docs/roadmap.md#simplify-the-existing-template) retires the custom exporter, project assembly and component installer. New integrations should work through direct use of the source.

## Installed foundation

Install the generation tools with `mise install --locked go just protoc buf` after reviewing and trusting the checkout. The full `mise install --locked` also installs Lychee for documentation checks. CI and release diagnostics validate the tool list, HTTPS sources and complete checksums for both supported platforms before constructing PATH. Run `mise lock --check --platform linux-x64,macos-arm64` after a pin update. Compare actual executable paths and hashes with `just doctor release` after installing the audit tools.

The [Just recipes](../justfile) call the [Go command](generator/main.go). Run from the repository root with a trusted checkout. The generator treats contract sources and installed tools as trusted build inputs. There is one runtime Go module.

| Input | Pin and evidence |
| --- | --- |
| Language and build | [Go 1.27.5](https://go.dev/doc/devel/release), unchanged in [go.mod](../go.mod). This patch includes JSON, MIME and HTTP fixes. The code uses strict [json/v2](https://pkg.go.dev/encoding/json/v2). [go-zero](https://github.com/zeromicro/go-zero/blob/v1.11.0/go.mod) and [goctl](https://github.com/zeromicro/go-zero/blob/tools/goctl/v1.11.0/tools/goctl/go.mod) require Go 1.25.0, [gRPC](https://github.com/grpc/grpc-go/blob/v1.86.0/go.mod) requires 1.26.0. The runtime and tool installs were tested on the declared floor. |
| Runtime | [go-zero 1.11.0](https://github.com/zeromicro/go-zero/releases/tag/v1.11.0), [grpc-go 1.86.0](https://github.com/grpc/grpc-go/releases/tag/v1.86.0), [protobuf-go 1.36.12](https://github.com/protocolbuffers/protobuf-go/releases/tag/v1.36.12). Inspect `go list -m all` for the selected graph. The go-zero module graph includes Redis, etcd, Kubernetes, database and exporter libraries. A module or linked package does not imply a running service. |
| Task runner | [mise.toml](../mise.toml) pins Just 1.59.0 and the external tool versions. Tested with mise 2026.12.8. `just tools` installs under ignored `.tools/bin`. `just verify-tools` checks the executables and the modules linked into all three generators. |
| Staging | [goctl 1.11.0](https://github.com/zeromicro/go-zero/releases/tag/tools/goctl/v1.11.0) with [protoc 37.0](https://github.com/protocolbuffers/protobuf/releases/tag/v37.0). The [tools module](tools/go.mod) selects x/net 0.65.0 and OpenTelemetry API and SDK 1.48.0. These address [x/net](https://pkg.go.dev/vuln/GO-2026-7051), [baggage](https://pkg.go.dev/vuln/GO-2026-6975) and [trace SDK](https://pkg.go.dev/vuln/GO-2026-6974) advisories. A plain versioned goctl install selects different indirect dependencies. |
| Wire output | [Buf 1.76.0](https://github.com/bufbuild/buf/releases/tag/v1.76.0), local protoc-gen-go 1.36.12 and [protoc-gen-go-grpc 1.6.2](https://github.com/grpc/grpc-go/releases/tag/cmd/protoc-gen-go-grpc/v1.6.2). Buf feeds plugin requests directly, so generated headers can show an unknown protoc version. The separately pinned compiler is used by goctl. |

### Mapping goctl to this repository

`just tools --api` verifies and installs only goctl. Add Buf when choosing an existing RPC peer. To create an RPC service, install the locked protoc and Buf, then run `just tools` to install goctl and both plugins. Both paths verify staged executables before moving them to `.tools/bin`. A worker needs only Go and its modules until it owns event schemas. Event schemas add Buf and protoc-gen-go.

`just add-service` checks the requested service. `just generate` and `just check` use the [generator](generator/main.go) to check the combined requirements of all profiles and event schemas before rendering. Neither command installs missing tools. Full CI runs `just verify-tools` before the shared source checks, even for an HTTP-only export.

The [renderer](generator/render.go) uses a physical temporary directory with private HOME, TMPDIR, module and workspace. goctl can [reformat and back up the API source](https://github.com/zeromicro/go-zero/blob/v1.11.0/tools/goctl/api/gogen/gen.go) and [update a workspace](https://github.com/zeromicro/go-zero/blob/v1.11.0/tools/goctl/util/ctx/gowork.go). Only a copy is exposed to goctl. Use one self-contained HTTP or RPC contract per primary service. Any producer can also own versioned event schemas. Keep service names, protobuf package and Go import layout stable.

| Source or upstream file | Published path relative to the project root |
| --- | --- |
| `api/http/NAME.api` via `goctl api go` | `services/NAME/internal/handler/routes.go` and `internal/types/types.go` within the same service. New handler and logic files use the [strict templates](templates/goctl/api). |
| `api/proto/NAME/v1/NAME.proto` via `goctl rpc protoc --client=false` | Server dispatch under `services/NAME/internal/server` and new [unary logic](templates/goctl/rpc). The staged protoc output allows goctl to resolve imports. |
| Same Protobuf source via [Buf generation](templates/buf.gen.yaml.tmpl) | In private staging only, Buf clears the temporary bindings and writes `internal/gen/NAMEv1`. Publish only those bindings, including the typed client. Avoid a semicolon package alias that goctl can misinterpret. Never run the clean template against a shared output directory. |
| `api/events/NAME/events/vN/*.proto` via [Buf](templates/buf.events.yaml.tmpl) | Generate `internal/gen/events/NAME/vN/*.pb.go` into staging after the RPC clean step. Pass the selected module path and the Go package `NAMEeventsvN` through the plugin's [file mapping](https://protobuf.dev/reference/go/go-generated/#package). No gRPC stubs are generated for events. |
| Top-level goctl main, etc, config and svc | Replace these one-time files with [project templates](templates) for `services/NAME/cmd/NAME/main.go`, `etc/NAME.yaml`, typed config and selected wiring. Double has an editable starter implementation. Workers get their own command, YAML and smoke case. |

Use `just schema` to lint each nonempty module. A bare workspace-wide `buf lint` expects both modules to have schemas. Keep event definitions self-contained within the producer and independent of RPC. `just contracts BASE_SHA` checks the two histories separately.

The peer option reads the existing profile and inspects a Buf descriptor. It never generates a peer server. A compatible Double method makes the starter call the peer and check its health for readiness, including with `--idempotency`. For a different contract the generator announces that Double stays local. The starter keeps a typed `ServiceContext.Peer` for future operations and omits the unused peer from readiness. Both variants check any required PostgreSQL pool. Revisit readiness and the smoke case together when adding a remote operation or implementing local replay.

### Publication and recovery

`new-project` reads an allowlist of committed Git blobs at HEAD. The exporter rejects replacements and ignore directives in the service module and replacements in the tool module. Create a new directory outside the source tree under an existing parent. Commit template edits before testing distribution. Staged or unstaged differences in `dev/generator/project.go` or `dev/internal/profile/assets.go` stop the export before staging. Unrelated edits remain outside the delivered inputs. The project includes the MIT notice and `.foundation.json` with source revision, module and generator format. It needs no Git history to add a service. Read the [product guide](templates/product.md).

Before computing the initial file hashes, the exporter sets the product mode and initializes `dev/policy/exceptions.json` to `[]`. The [product security owner](templates/product-security.md#risk-acceptance) reviews exceptions independently. Leave existing product policies intact when upgrading or reverting the exporter.

`service.profile` records peer selection, regenerated SHA-256 digests and one-time goctl paths. Commit it with the contract. Treat it as generator-owned. Updating a profile by hand cannot rewire editable code. The generator does not delete obsolete editable files. Review removed operations and reconcile changed signatures in existing code yourself.

Before rendering, `generate` and `check` use the [same ownership rules](internal/profile/profile.go) as the repository inventory. A service profile, command or smoke directory, service Go source or HTTP, RPC or event contract identifies an owner. Documentation alone creates no service. Restore a missing `services/NAME/service.profile` from the last good revision. Discovery needs neither a Git index nor a successful build, so generation can repair missing routes and bindings.

RPC owners reserve `internal/gen/NAMEv1` and event producers reserve `internal/gen/events/NAME` for generated Go bindings. Unexpected Go files there block publication. Review them against the contract and move handwritten code out of those directories. The generator leaves these files in place. Handlers and logic can share directories with generated code.

All services render before [publication](generator/publish.go). Existing generated files must match their last digest. Missing generated files can be rebuilt. New outputs cannot replace untracked files. Use a single writer on a local Unix filesystem supporting hard links. The generator takes `.foundation.lock`, checks destination paths and all hashes, then publishes each file by link or rename. Stop other edits during this operation. Rollback on I/O failure is best effort. A power loss can interrupt a multi-file update. Preserve your edits, inspect any reported `.generate-*/old` backups and restore affected paths from the last good revision. Remove a stale lock only after confirming the writer has exited. Regenerate and run checks before committing. For an incompatible upgrade restore the prior pins, templates, module files and generated sources together.

## Responsibilities

The [verification driver](ci.sh) and [recorder](verify.py) run in both checkouts. The source template alone loads [focused checks and reference test names](template_checks.py) and [independent adoption](product.sh). A missing template policy blocks verification. Products require matching module, provenance and distribution metadata and take the complete PR path. They do not generate or wait for another product. Keep the two mode-specific inputs outside the distribution allowlist.

For PostgreSQL exports the [migration command](migrate/main.go) and [packager](migrations.py) accompany the component. `just check-migrations BASE_SHA` checks the committed append-only prefix and lint policy. Packaging uses the actual command inventory and service-owned verify.sql. See [release and recovery](../docs/operations/release.md#postgresql-artifacts).

| Path | Responsibility |
| --- | --- |
| `dev/templates` | Small goctl overrides and project assets needed for layout, trusted defaults and selected capabilities. |
| `dev/generator` | Resolve inputs, validate dependencies, stage output and present diffs. Use existing tools for protocol generation. |
| [dev/repo](repo) and [profile](internal/profile) | Discover and link commands. Select the Go package files and embedded assets required by each Linux target. |
| [dev/ci.sh](ci.sh) and [verification](verify.py) | Bind the event, tested revision and named results to a single attempt. Run source, product, security, image and handoff checks. |
| `service.profile` in a service | Declare the service kind, selected components, peers and commands. Never store credentials here. |
| Root `justfile` and `mise.toml` | Expose stable commands and tool versions used by developers and CI. |

## File ownership

* **Regenerated.** Route registration, transport types, server dispatch and shared bindings come from their contracts. Never modify generated output by hand. `just check` compares the files with a fresh render.
* **Scaffolded once.** Entrypoints, handlers, logic, service context, configuration, the [HTTP operation test](templates/product.md#check-the-first-business-edit) and black-box probes can acquire product edits. Preserve them on regeneration. Check actual ownership against the pinned goctl release.
* **Service-owned.** Business rules, migrations, tests and external adapters always require deliberate product changes.
* **Template-owned.** Build files, workflows, scripts and standard module integration arrive as reviewable versioned changes. Never overwrite local changes silently.

The [distribution list](generator/project.go) names each committed input, including tests for the shipped CLI. Add new shared inputs there and exercise their installed behavior. The exporter rewrites Go imports, installs the product policy and maps the product guides and [service command entrypoint](templates/product-generator.go.tmpl) to their final paths. Only the source template has [distribution tasks](template.just), the project exporter, its tests and adoption fixtures. The versioned `.foundation-files.json` records hashes of the initial distribution. User edits after adoption are expected.

Update [mise.toml](../mise.toml), regenerate [mise.lock](../mise.lock) with `mise lock --platform linux-x64,macos-arm64` and review all checksums. Verify the pinned Docker plugin checksums against upstream releases when changing the versions in [tools.sh](tools.sh).

### Updating the Go tools

The [product check](product.sh) installs tools in a fresh home and sets `MISE_CEILING_PATHS` to the staging directory. To check isolation, run `just verify-product` with `TMPDIR` inside a directory containing an unrelated mise configuration. Keep the product lock unchanged.

The only nested module is [dev/tools](tools). It has no Go source files. Run `go -C dev/tools list tool` to see the four commands. Use `go -C dev/tools get -tool PACKAGE@VERSION` for a reviewed update and `go -C dev/tools mod tidy` to refresh its [sums](tools/go.sum). Review the selected x/net and OpenTelemetry versions before committing. Keep go-licenses and Skopeo separate because of their build dependencies and Skopeo's build tags.

Run `just tools`, `just audit-tools`, `just verify-tools` and `just check`. The installer stages each selection in a temporary GOBIN and [checks](generator/tools.go) the module-built binaries against the tool declarations, versions and sums before publication. Inspect `go version -m -json .tools/bin/goctl` and the plugin builds. A common Go directive can change compatibility settings and linked dependencies even when the command version stays fixed. Regenerate twice, check for drift and run full verification, including both module graphs, security and an independent product. To undo the module migration, revert both manifests, installation, verification, export and CI configuration together.

## Compose a service

The primary kind is `api`, `rpc` or `worker`. Additional executable roles, such as an Outbox relay, are explicit. A peer client must not silently create a new server. Validate service names, prevent paths escaping the destination, resolve peer owners and reject missing requirements before touching the checkout.

`add-service` supports `--rpc-client=NAME`. Create the peer first. Select the shared assets on **new-project** and use [the product guide](templates/product.md#add-a-durable-command) to wire a command. The exporter resolves implied prerequisites into `.foundation.json`. Cache stays independent. The service profile records the primary selection. Each worker case names its mode and, for durable work, its role. Secondary workers use `just add-worker NAME COMMAND` with optional `--jobs`, `--outbox` or `--inbox`. Omit all three to create a ticker. Identity and observability remain planned.

| Option | Result |
| --- | --- |
| `--postgres` | Optional export of the pgx constructor, Goose tool, operator SQL and recipe. Each command opts in through its actual imports and Postgres YAML. The owner supplies migrations. |
| `--cache` | Direct go-redis with verified TLS, standalone Valkey configuration and client tests. The service defines display freshness and admission. |
| `--rpc-client=catalog` | Installed typed peer connection, deadlines and shutdown. Depend on the contract only. |
| `--jetstream` | nats.go connection, deployment-owned stream and consumer setup with the NATS CLI. |
| `--outbox` | Selects PostgreSQL, jobs and JetStream. API and RPC producers get a transactional enqueue helper. A separate `cmd/<name>-worker` hosts the relay. The author supplies the destination policy and recovery authorization. |
| `--inbox` | Selects PostgreSQL and JetStream. Adds consumer ledger, payload digest, quarantine, durable pull and replay checks. |
| `--jobs` | Selects PostgreSQL. Adds matching rivermigrate, typed work and a separate `cmd/<name>-jobs` for producers. A primary local worker keeps its own name. |
| `--idempotency` | Selects PostgreSQL and supplies a receipt migration and key parser. The API author defines trusted scope, input equality, saved results and recovery. |
| `--identity` | Verified principal, pre-read guard, operation policy hooks and a deterministic JWKS test fixture. |
| `--observability` | Optional OTLP wiring and shared [diagnostic profile](../docs/technology.md#observability). |

The [worker generator](generator/workers.go) resolves each owner's River executors from command cases. It checks the current `internal/jobregistry/registry.go` against those cases before changing the registry. Restore a missing registry from the reviewed revision. Keep callbacks in the editable commands. [Add the second queue](templates/product.md#add-publication-to-an-existing-jobs-worker) before enabling new writers.

Include testkit as test-only support for selected capabilities. Share prerequisites once per owner. Report implied dependencies in the preview. Require an explicit selection of database ownership before introducing a persistent store. A configuration cannot be called complete until its generated project builds, starts, tests and shuts down.

## Later component changes

An unknown `new-project` option is identified by its position after the destination, starting at 1. Its value stays out of the error. Pass `--postgres` and `--cache` at most once each, in either order. The exporter uses the same component keys for the installed files and `.foundation.json`.

The [component files](internal/profile/assets.go) have one owner shared by the exporter and inventory reader. The exporter rejects incompatible module replacements and ignore directives, runs Go module resolution in the staged product and computes the delivery inventory from the resulting files. The [live command check](repo/data.go) validates the module, origin format, generation version and selected files. Presence of an indirect dependency never starts a service. Initial hashes describe delivery. They do not freeze editable files after adoption.

Use the [component guide](component.md) to add Messaging to a committed product. Preview recreates the old export, renders the approved starter and tests the merged product in isolation. Review the patch and the return procedure before staging it. Keep applied migrations through rollback and retirement.

Preserve a plain Go build from committed generated files. No running generator, Docker daemon or tool installer should be needed to run a unit test.
