# Local Go services

This checkout stands alone. With Go 1.27.5, check the fresh export from the root before adding any services.

```sh
go mod tidy -diff
go build -mod=readonly ./...
go test -mod=readonly -count=1 ./...
```

These commands also work with committed generated files and require no running infrastructure. Until you add a service, `just list-targets` reports `no services found`. Repository checks and release preparation require at least one service command.

## Start one API

Review `mise.toml`, `mise.lock` and the Just recipes. A standalone API uses Go, the checked goctl build and standard Unix utilities. The commands below use mise, Just and Bash. Allow downloads for the initial tool and module installation.

```sh
mise trust
mise install --locked go just
export PATH="$(mise bin-paths go just | paste -sd: -):$PATH"
just tools --api
just add-service solo api
go build -mod=readonly ./...
go test -mod=readonly -count=1 ./...
go run ./services/solo/cmd/solo
```

In another terminal run the following commands.

```sh
curl -i http://127.0.0.1:8080/readyz
curl -i -H 'Content-Type: application/json' --data '{"value":5}' http://127.0.0.1:8080/v1/double
```

Expect HTTP 200 with `{"result":10}`. Stop with Ctrl-C. No database or external service is needed.

## Add a pair or a worker

For a worker, Go with the module dependencies is enough. Run `go run ./dev/generator add-service pulse worker` and `go run ./services/pulse/cmd/pulse`. With Just, use `just add-service pulse worker` and `just run pulse`. The worker logs ticks and provides no durable delivery.

An API that selects an existing RPC peer also needs Buf to read its descriptor. Creating the RPC service itself, regenerating a project that includes one and running `just check` need the full generator set. Use the same setup for `just foundation`.

```sh
mise install --locked go just protoc buf
export PATH="$(mise bin-paths go just protoc buf | paste -sd: -):$PATH"
just tools
just add-service maths rpc
just add-service calc api --rpc-client=maths
just check
just run maths
```

In another terminal run `just run calc` and repeat the requests above. Both APIs default to port 8080. Edit `services/solo/etc/solo.yaml` before running both. Calc returns 503 when Maths is down. Its `/livez` stays healthy.

## Add a feature

Choose a lowercase service name beginning with a letter, using at most 31 letters and digits. Select an existing RPC peer when creating an API. The generator injects one typed client. For a customized peer implement the business call explicitly in the new service. Service and protobuf package names are fixed at creation.

Edit the appropriate file under `api/http` or `api/proto`. Start with a static JSON POST or unary method. Add this inside the service in `api/http/solo.api`.

```text
@handler Repeat
post /v1/repeat (DoubleRequest) returns (DoubleResponse)
```

Run `just generate`. Review the contract diff and implement the new operation in `services/solo/internal/logic/repeatlogic.go`. Return an explicit response. Check required pointer fields before use. Add tests beside the code, then run `just fmt` and `just foundation`. For RPC evolution keep old fields, add optional fields or methods and review compatibility with `buf breaking --against '.git#branch=YOUR_BASE'` after committing a baseline.

Handlers translate input and public problems. Check authorization before reading a protected body. Keep domain decisions independent of the framework. ServiceContext owns selected connections and supplies dependencies. Do not edit generated routes, HTTP types, RPC servers or shared bindings. The generator preserves existing handlers, logic, configuration, commands and service contexts. Review removed operations and reconcile edited signatures manually. Commit service.profile with each generation. Use a single writer. On conflict restore the last generated version from Git and apply the change to the contract instead. Restore the last clean commit on interrupted publication. Review .foundation.json before adopting future template changes.

If generation reports a missing `services/NAME/service.profile`, restore that profile from your last good revision or backup. Commands, smoke directories, Go source and contracts all identify services. A README alone is fine. Run `just generate` to rebuild missing routes or bindings even if the project cannot compile yet. An unexpected Go file under an RPC service's `internal/gen/NAMEv1` blocks generation. Review it and move handwritten code elsewhere. The generator never removes it.

## Verify the product

Run `just --list` for the grouped commands. `just generate` checks the tools needed by the project's profiles before rendering. `just verify-tools` checks the full generator set. For image and smoke commands add the locked jq. Before repository verification run `mise install --locked` and put the directories from `mise bin-paths` on PATH. Use `just doctor` for the core setup or `just doctor image` for Docker and jq.

Use `mise lock --check --platform linux-x64,macos-arm64` to check the platform records after updating the tool list. Keep required private proxy settings in the local environment and out of shared logs.

Product PRs run the complete verification for this repository. No source-template checkout, companion runner or second export is needed. Keep `dev/policy/mode` set to `product`. Preserve the source revision, module name and initial inventory in `.foundation.json` and `.foundation-files.json` during normal development. Review them together when upgrading the starter.

Use `just test solo` while editing. Run `just verify-change BASE_SHA` on a clean commit with the locked tools on PATH to reproduce the PR checks. Product PRs receive full verification. Keep the strict `repository-required` status. Main pushes check history and secrets. After enabling protection run Repository manually on main with a distinct known ancestor to seed nightly full verification. Repeat if run history expires. A failed full check blocks candidate preparation until the repair passes.

Review the initial file inventory in `.foundation-files.json`. Its hashes describe the files as delivered before product edits. The module and source commit are in `.foundation.json`. Service contracts and generated hashes live in the service tree. Update the editable black-box checks in `services/<service>/smoke/<command>` as public behavior changes. Run `just build solo` to produce `out/bin/solo/solo/app`.

The only nested module is [dev/tools](dev/tools/go.mod). Keep it free of Go source and replacements. It pins goctl, both Protobuf plugins and govulncheck separately from the service graph. Review `go -C dev/tools list tool`, update the tool module and its sums together, then rerun `just tools`, `just audit-tools` and `just check`. From a clean commit, run `just security` to scan both modules, the four tool targets and installed generator binaries.

Initialize Git and commit the project after adding a service. Configure [private reporting](SECURITY.md) and review both workflows and the policies under `dev/policy` before enabling CI. Assign a product security owner for [risk acceptance](SECURITY.md#risk-acceptance). The product starts with no scanner exceptions.

Run the full checks on a Linux amd64 runner with Docker, Compose, Buildx, Python 3.11+, Bash, Git and network access to public tools and advisory databases. Run `just audit-tools` and `just doctor release`. On the first clean root commit run `just bootstrap`. For later changes use `just pr BASE_SHA` with the full prior commit ID available locally. Check `out/reports/checks.json` after success.

Run `just smoke solo` for one [containerized check](deploy/README.md). Read the [image contract](build/README.md) and [candidate guide](docs/operations/release.md) before preparing a release.

## What the template checks

The template's adoption check adds the first API to a freshly exported project inside a Linux amd64 container. It mounts the product and an empty tool cache. The source checkout, its generators, Docker credentials and the Docker socket stay outside. The check uses the Go image pinned in the Dockerfile and verifies the Linux mise binary against the workflow checksum. It installs the locked generation tools, adds the service and regenerates it twice. A second container exercises a worker project with the same temporary cache.

The plain Go test uses the committed API and worker projects and a separate module cache. After downloading dependencies it probes the API, waits for worker ticks and checks shutdown with external networking disabled. Product bootstrap and image checks run separately with a local Docker daemon. An emulated run on macOS is development evidence. Use native Linux amd64 for release checks.

## Limits

Local loopback only. No identity or remote trust. Public operations take one uncompressed UTF-8 JSON object within MaxBytes. Errors use application/problem+json. RPC and HTTP handlers must cooperate with cancellation. Use `-f` with a different YAML file when running binaries directly. The root module, mise.toml, Just recipes and generator checks pin the build inputs. Keep product credentials outside source control.
