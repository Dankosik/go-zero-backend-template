# ADR 010 — Build one selected Go command

## Decision

Build committed source directly with Go. Use a single [Dockerfile](../../build/Dockerfile) when the product needs an image. The build argument `TARGET` selects a main package and defaults to `./examples/standalone/cmd/standalone`. Match the builder to the module's Go version, download and verify dependencies before offline compilation, disable CGO and copy the executable into a non-root runtime (`USER 65532:65532`). Set `ENTRYPOINT ["/app"]` with no default `CMD`. Keep configuration, migration inputs, operator approvals and credentials outside the image.

Keep the build context narrow through [`.dockerignore`](../../.dockerignore): allow only `go.mod`, `go.sum`, `internal/`, `services/`, `examples/` and `cmd/` so product packages and `go:embed` assets enter the build while tests, `testdata`, `etc`, `integration`, dotfiles, logs, keys, certificates and secret files stay out. See the [build guide](../../build/README.md) for product layout, `goctl` staging regeneration and container launch recipes.

Run [the smoke test](../../dev/smoke_image.sh) against the images built in that invocation. Verify `65532:65532`, `ENTRYPOINT ["/app"]` and an empty `CMD` across Standalone, a representative migrator (`--plan`, `--check` and zero-argument refusal without `-f`) and a representative RPC pair (`quotes` calling `rates` over gRPC in an isolated loopback namespace, including peer-loss detection and clean SIGTERM exits). The [integration suite](../../tests/README.md) tests application processes with prebuilt binaries so exercising a database or broker failure requires no image build.

## Consequences

Every product command builds with the same `docker build -f build/Dockerfile --build-arg TARGET=... .` invocation without special build targets or `--entrypoint` workarounds. Servers, workers and recovery commands pass `-f <config>` explicitly at launch. Migrators receive only their own CLI contract (no arguments for local runs, `--plan`, `--check` or `--release ...`) with a read-only working directory holding `migrations/` and `verify.sql`.

A single build target can travel with a copied product. Each product selects its own process list, command arguments, assets, configuration mounts, peer requirements and supported architectures. Green template smoke checks do not establish that a product's own commands can start in their deployment environment.

The template supplies build inputs and representative checks. It does not publish artifacts or certify shipped images. The [adopter](007-release.md) owns the release process, including any required image inventory, provenance, scans, signing, distribution notices, rollback and checks against actual deployment roles.
