# ADR 010 — Build one selected Go command

## Decision

* **Single Dockerfile:** Build committed source with Go via one [Dockerfile](../../build/Dockerfile) and `--build-arg TARGET=<main-pkg>` (default `./examples/standalone/cmd/standalone`). Match builder to module Go version, verify dependencies before offline build, disable CGO, run as `USER 65532:65532`, set `ENTRYPOINT ["/app"]`, and leave `CMD` empty.
* **External inputs:** Keep config, migrations, approvals, and secrets outside images; narrow context via [`.dockerignore`](../../.dockerignore) (rules, layout, and launch recipes live in [build guide](../../build/README.md)).
* **Verification:** [`smoke_image.sh`](../../dev/smoke_image.sh) verifies the runtime contract across Standalone, migrator, and RPC pair images ([build guide](../../build/README.md#quick-check-in-this-repository)); [integration tests](../../tests/README.md) run prebuilt binaries without image builds.

## Consequences

* Every command builds via `docker build -f build/Dockerfile --build-arg TARGET=... .` with no extra targets or `--entrypoint` overrides; launch passes CLI flags explicitly ([process matrix](../../build/README.md#process-matrix)).
* One Dockerfile travels with adopted products, which own processes, arguments, mounts, peers, and architectures. Template smoke checks never validate product commands in target environments, and the template neither publishes nor certifies images—provenance, scans, signing, notices, and rollout belong to the [adopter](007-release.md).
