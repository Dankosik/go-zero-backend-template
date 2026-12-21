# Generation and tooling

[Developer commands](../docs/development/README.md) · [Service layout](../docs/architecture/README.md) · [Source ownership](../docs/decisions/003-distribution.md)

Build and test from committed bindings with `go build ./...` and `go test -count=1 ./...`. An application needs only its own module, settings and selected runtime resources. Follow the [independent HTTP example](../docs/development/README.md#use-a-pattern-in-a-product) to adapt the source.

## Installed foundation

For development use Python 3.11 or later and the locked versions of Go, Just, protoc and Buf. In a reviewed checkout, install them with `mise install --locked go just protoc buf` and put those binaries on PATH. Run `just tools` to install the local Go tools. Use `just doctor` or `just doctor image` for diagnostics. Full verification also uses the remaining [locked tools](../mise.toml) and `just audit-tools`.

| Input | Pin and evidence |
| --- | --- |
| Language and build | [Go 1.27.5](https://go.dev/doc/devel/release), unchanged in [go.mod](../go.mod). This patch includes JSON, MIME and HTTP fixes. The code uses strict [json/v2](https://pkg.go.dev/encoding/json/v2). [go-zero](https://github.com/zeromicro/go-zero/blob/v1.11.0/go.mod) and [goctl](https://github.com/zeromicro/go-zero/blob/tools/goctl/v1.11.0/tools/goctl/go.mod) require Go 1.25.0, [gRPC](https://github.com/grpc/grpc-go/blob/v1.86.0/go.mod) requires 1.26.0. The runtime and tool installs were tested on the declared floor. |
| Runtime | [go-zero 1.11.0](https://github.com/zeromicro/go-zero/releases/tag/v1.11.0), [grpc-go 1.86.0](https://github.com/grpc/grpc-go/releases/tag/v1.86.0), [protobuf-go 1.36.12](https://github.com/protocolbuffers/protobuf-go/releases/tag/v1.36.12). Inspect `go list -m all` for the selected graph. The go-zero module graph includes Redis, etcd, Kubernetes, database and exporter libraries. A module or linked package does not imply a running service. |
| Task runner | [mise.toml](../mise.toml) pins Just 1.59.0 and the external tool versions. Tested with mise 2026.12.8. `just tools` installs under ignored `.tools/bin`. `just verify-tools` checks the executables and the modules linked into all three generators. |
| Staging | [goctl 1.11.0](https://github.com/zeromicro/go-zero/releases/tag/tools/goctl/v1.11.0) with [protoc 37.0](https://github.com/protocolbuffers/protobuf/releases/tag/v37.0). The [tools module](tools/go.mod) selects x/net 0.65.0 and OpenTelemetry API and SDK 1.48.0. These address [x/net](https://pkg.go.dev/vuln/GO-2026-7051), [baggage](https://pkg.go.dev/vuln/GO-2026-6975) and [trace SDK](https://pkg.go.dev/vuln/GO-2026-6974) advisories. A plain versioned goctl install selects different indirect dependencies. |
| Wire output | [Buf 1.76.0](https://github.com/bufbuild/buf/releases/tag/v1.76.0), local protoc-gen-go 1.36.12 and [protoc-gen-go-grpc 1.6.2](https://github.com/grpc/grpc-go/releases/tag/cmd/protoc-gen-go-grpc/v1.6.2). Buf feeds plugin requests directly, so generated headers can show an unknown protoc version. The separately pinned compiler is used by goctl. |

### Mapping goctl to this repository

Run `just generate` for all contracts. To narrow a change, select one surface. [The binding check](bindings.py) verifies the required tools before rendering, stages goctl in a temporary module and compares or writes only derived files. Staging isolates goctl's input formatting, backup files and service scaffolds. The application never imports the staging directory.

| Command | Tools | Source and output |
| --- | --- | --- |
| `just generate http` | `just tools --api` installs goctl | Route registration and request/response types for [Standalone and Quotes](../api/http) and the [Invitations example](../tests/adoption/invitations.api) |
| `just generate rpc` | goctl, protoc, Buf and both Go plugins | Rates server dispatch from goctl. [Buf](../buf.gen.yaml) owns shared Go messages and gRPC bindings for Rates and the Catalog fixture. |
| `just generate events` | Buf and protoc-gen-go | [Event configuration](../buf.events.yaml) maps [Orders](../tests/adoption/testdata/messaging/api/events) and [Invitations](../tests/adoption/invitations/testdata/events/api/events) events to their typed Go packages. |

A plain worker with no contract has no generation dependency. `just verify-tools` checks the complete set even if a particular operation uses only a subset. Run `just schema` for lint, `just check` for reproducibility, formatting, module checks, vet, tests and builds, and `just contracts BASE_SHA` to check a committed change against its ancestor. For a new binding, make its destination explicit and test registration, decoding and the response. A new handler or method needs a service implementation before it can serve traffic.

## File ownership

* **Regenerated files** include route tables, HTTP types, RPC server dispatch and Protobuf bindings. Edit the source contract. Inspect the resulting diff and regenerate twice from a clean checkout. Never edit generated code by hand.
* **Service code** includes commands, handlers, logic, configuration, migration history, authorization, worker registrations, operation tests and smoke probes. Change these together as needed. A renamed or removed operation requires owner review of its callers and old bindings.
* **Repository checks** live in [dev/repo](repo), [the PR selector](pr_gate.py) and [the verification driver](verify.py). Use `just list-targets --json` to see commands and peers. Validate imports including tests with `go run ./dev/repo boundaries`. The [image driver](images.sh) uses the actual Linux build inputs. [The handoff](../docs/operations/release.md) identifies the release and operational responsibilities outside the repository.

## Updating the Go tools

[dev/tools](tools) is a separate module. Use `go -C dev/tools list tool` to list the four commands. For a reviewed upgrade run `go -C dev/tools get -tool PACKAGE@VERSION`, then `go -C dev/tools mod tidy`. Inspect the selected module changes and sums. Keep go-licenses and Skopeo separate because of their build dependencies and Skopeo's build tags.

For external pin changes update [mise.toml](../mise.toml), regenerate [mise.lock](../mise.lock) with `mise lock --platform linux-x64,macos-arm64` and review the checksums. When changing Docker plugins verify the checksums in [tools.sh](tools.sh) against upstream releases.

Run `just tools`, `just audit-tools`, `just verify-tools` and `just check`. Inspect `go version -m -json .tools/bin/goctl` and the plugin builds. A Go directive change can affect linked dependencies even with identical command versions. Review regeneration, module verification and the affected runtime behavior together.
