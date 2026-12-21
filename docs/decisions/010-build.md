# ADR 010 — Build batches and the product boundary

**Accepted, 16 December 2026.** Repository maintainers own build policy and distribution. This refines [003](003-distribution.md) and [009](009-repository.md). The trust boundary in [007](007-release.md) stays in force.

## Decision

**Locked link checker, 20 December 2026.** Install Lychee through the same two-platform mise lock as other verification tools. Keep the generation-only installation independent. Verify the tool inventory, archive sources and digests before using the locked paths. File hashes in the report identify installed executables separately from download checksums. Revert the lock, installer and verifier together if a supported platform loses a verified archive.

**Local image groups, 20 December 2026.** A second build can replace both checkout tags between a build and its probe. Updating one shared reference at a time also exposes a mixed group when inspection of a peer fails. Serialize local tag writers, check every selected ID against Bake metadata and replace the shared map once. Hand each startup its own plan and selected IDs before releasing the writer lock. Interactive state tracks container IDs so a label collision cannot authorize project-wide removal. Keep cleanup deadlines independent of probe cancellation. Retain incomplete startup state for targeted recovery because a daemon can finish creating a container after the client times out.

**Verification ownership.** A server handoff uses the selected commands, their required peers and the database inputs needed by related roles. A repository-wide change still needs checks across its affected consumers. Keep application probes, notices, actual image identities and migration inputs with the code that uses them. [ADR 007](007-release.md) assigns registry trust, rollout and production acceptance to the operator.

Use the physical run directory consistently so Skopeo matches the intended OCI paths. Keep the exception for unsigned local OCI inputs limited to that group's image directory.

Serialize writers to the Go build cache mount within a Bake batch. On the shared Dockerfile patch, template image builds took [132 seconds](https://github.com/Dankosik/go-zero-backend-template/actions/runs/49817878209) and [134 seconds](https://github.com/Dankosik/go-zero-backend-template/actions/runs/49819343941) with a locked mount, compared with [246 seconds](https://github.com/Dankosik/go-zero-backend-template/actions/runs/49817870124) and [186 seconds](https://github.com/Dankosik/go-zero-backend-template/actions/runs/49819355107) with concurrent writers. These are small hosted samples. Recheck both cold and warm behavior if the targets or runner capacity change.

Keep plain Go as the first path through a checkout. Just names tasks, Go discovers and links commands, Buildx Bake schedules their container builds and Skopeo transfers the saved bytes. Reuse the same Dockerfile for local and verified images. Use the same runtime probes for local and verified images.

Discover commands once per image batch and discard the inventory after use. Validate the selected commands and peers against the sources in the checkout. Each target needs its own platform-specific dependency query so its context excludes unrelated inputs.

Use the [same Go inspection](../../dev/repo/build.go) for linked commands and for the executable extracted by the image driver. Reading Go build information and ELF program headers directly removes dependence on host utilities and an inspection container. Require a static Linux executable without an interpreter or dynamic segment. Compare against an independent build during image verification.

## What stays in the repository

| Responsibility | Why a generic tool alone is insufficient |
| --- | --- |
| [Command inventory](../../dev/repo/discover.go) and [contexts](../../dev/repo/context.go) | A package query sees active packages. The repository must also detect a disabled entrypoint, missing configuration, unexpected peer or forbidden embedded asset. The image matrix comes from the resulting plan. |
| [Image driver](../../dev/images.sh) | Provide curated contexts, isolate temporary resources and reconcile each planned image with its saved digest. No separate list of Bake services or generated HCL. |
| [Runtime probes](../../dev/internal/probe) | A healthy container alone cannot demonstrate peer recovery, completion of active work during drain or a clean worker stop. Service owners supply the operation. |
| [Test recording](../../dev/verify.py) and [evidence validation](../../dev/evidence.py) | Record named Go events at execution. Reconcile the plan, phases, actual binary, OCI graph, inventory and probe subjects before accepting a complete run. |
| [Security policy](../../dev/security.py) | Scanners find issues. The project binds results to the tested manifest and enforces database freshness and exception scope. Use [Grype's supported settings](https://oss.anchore.com/docs/reference/grype/configuration/) and database commands instead of reading its private cache files. |

## Alternatives and costs

The [comparison](../../tests/repository-build.md) evaluated the same three services. The sequential driver is a viable fallback for a constrained runner. Bake is already in the pinned Buildx plugin. Its [matrix](https://docs.docker.com/build/bake/matrices/) removes per-process build invocation logic and its [OCI exporter](https://docs.docker.com/build/exporters/oci-docker/) removes the builder's need to share the registry network namespace. The price is a small HCL file, host storage and potentially concurrent compilation. Bake has no authority to decide which services exist.

`ko` produced the same Go binaries and handled the real traffic when given explicit arguments. Adopting it would require changing the startup and asset contracts and providing equivalent build provenance. Adding a postprocessor or maintaining a second image path would increase the work for adopters. Reconsider if these contracts change. Introducing another task engine or release orchestrator would still leave discovery, service behavior and artifact verification to the repository.

## Updates and reversal

If batch preparation changes the selected IDs or context bytes, revert the CLI and image driver together to preparing one context at a time. Keep the same Bake matrix, Dockerfile and evidence layout.

To reverse the local handoff, revert the image writer, smoke wrapper and probe reader together. The shared map and interactive group keys are unchanged. Use `just down S/C` for each running group before rollback. Follow [targeted recovery](../../deploy/README.md#recovery) for interrupted runs.

Review changes to the image driver, Bake file, workflow, CLI entry point, policy scripts and verifier together. Test digest preservation, image isolation and the affected probes before adopting a change in an independent product.
