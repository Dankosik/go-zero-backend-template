# ADR 010 — Build one selected Go command

## Decision

Build committed source directly with Go. Use a single [Dockerfile](../../build/Dockerfile) when the product needs an image. The build argument `TARGET` selects a main package and defaults to `./examples/standalone/cmd/standalone`. Match the builder to the module's Go version, download and verify dependencies before offline compilation, disable CGO and copy the executable into a non-root runtime. Keep configuration and credentials outside the image.

Run [the smoke test](../../dev/smoke_image.sh) against the image built in that invocation. Check the configured user `65532:65532`, mount Standalone's configuration read-only, run the probe in the same isolated network namespace and verify a clean exit on SIGTERM. The [integration suite](../../tests/README.md) tests application processes with prebuilt binaries so exercising a database or broker failure requires no image build.

## Consequences

A single build target can travel with a copied product. Each product selects its own process list, entrypoint arguments, assets, configuration mounts, peer requirements and supported architectures. A migration command needs its SQL and different arguments. A green Standalone smoke does not establish that other commands can start in their deployment environment.

The template supplies build inputs and representative checks. It does not publish artifacts or certify shipped images. The [adopter](007-release.md) owns the release process, including any required image inventory, provenance, scans, signing, distribution notices, rollback and checks against actual deployment roles.
