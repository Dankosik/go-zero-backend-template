# Image contract

## Local images

Run `just list-targets` to see the service and command pairs. Use `just image S/C` for one command and its declared peers, `just image S` for the primary command `S/S`, or `just images` for all commands. These tasks need Docker with Buildx, Bash, jq and shasum. They load images for the Docker host. The supported cross-build and verification target is Linux amd64.

The [image driver](../dev/images.sh) prints the paths of the resulting `out/local/images/S/C/image.json` records. The checkout path determines the local tag prefix. Rebuild after changing source. These images may contain uncommitted changes and have no release status.

Local builds in one checkout serialize tag updates. The driver checks every selected Docker image ID against its Bake target before replacing `out/local/refs.json` in one rename. A failed build or inspection leaves the previous map intact. Entries outside the selection survive a successful update. Tags can change during a failed build, so rerun the build before using them.

Each `just up` and `just smoke` gets its own plan and ID map from that build. The driver releases the build lock before [running containers](../deploy/README.md). Another build can update the shared map during a probe. Local IDs only identify images in the local daemon. Release verification still requires the retained OCI index and the exact runnable manifest.

## Build and runtime

The batch root contains `plan.json` for exactly the selected commands. Each Bake target sees only its own subdirectory. Interactive startup takes its private plan and IDs from the same batch.

The driver asks `dev/repo contexts` to discover commands once per batch. For each selected command it queries the target platform's dependencies and copies module metadata, active Go sources, assembly files, headers and allowed embedded assets into a separate directory. The [ignore file](../.dockerignore) applies a second filter. Passing the checkout directly to Docker bypasses dependency selection.

To inspect the inputs without Docker, run `go run ./dev/repo contexts DEST linux/amd64 [S[/C]]` with a new destination. Omit the selection for all commands. The command writes each context under `DEST/S/C` and prints the IDs after the entire batch succeeds. For one command without peers, use `go run ./dev/repo context S/C DEST [linux/amd64|linux/arm64]`. Both forms support Linux amd64 and arm64.

The [Bake matrix](docker-bake.hcl) consumes the selected IDs from the checked plan. There is no service list to maintain in HCL. One invocation builds the batch and loads local tags or writes separate OCI layouts. Buildx may schedule targets concurrently.

The [Dockerfile](Dockerfile) checks the Go patch against `go.mod`, downloads and verifies modules in a separate layer and checks both module files for changes. Compilation uses the package directory, disables CGO and network access, and keeps only the Go build cache in a mutable cache mount. The builder uses the Dockerfile frontend bundled with BuildKit. Credentials have no build argument or layer in this workflow.

The runtime adds one root-owned executable at `/app` with mode 0555 to Distroless. It starts as UID and GID 65532 with `/app -f /config/service.yaml`. Mount one readable YAML file there read-only. Keep secrets outside the build context. The source label uses the GitHub repository when available and otherwise the Go module address. The revision label identifies the checkout, with a local marker for interactive builds.

## Verification

Resolve the output directory to its physical path before preparing the plan, Bake output and Skopeo policy. If Skopeo rejects that input, compare its policy scope with the physical layout path and retry in a fresh directory. Keep the default rejection outside this run's image directory.

Run `just audit-tools` and `just verify-images S/C` from a clean checkout on an isolated Linux amd64 runner with a local Docker socket, Docker Engine 28 or later, Buildx, Compose, curl, Skopeo and the repository security tools. Local cross-platform runs require Linux amd64 emulation, `sort -z` and `sha256sum`. They provide development feedback. Native Linux amd64 CI is required for release evidence.

Select one command to cover its RPC peers and database siblings using the [smoke selection](../deploy/README.md#data-commands). The driver saves this group as the run plan. Use `just verify-images` without a target for all commands. For the complete batch it uses `contexts DEST linux/amd64 --plan FILE` to compare the saved plan with the complete current inventory. PR runtime checks use `--focus FILE` for an ordered subset including all declared peers. Both saved-plan modes reject stale records, unknown or duplicate IDs and missing peers before Bake. On a mismatch, check the selected checkout and repeat verification with a fresh plan.

Each run creates a private Docker bridge and an ephemeral registry published only on a random loopback port. A fresh BuildKit container uses a bridge for its build steps and writes OCI layouts directly to the host. The builder needs no registry access for export. The temporary Docker configuration contains only CLI plugin links.

Buildx checks the shared Dockerfile separately, then Bake emits one OCI index per command with SLSA v1 provenance. The commit timestamp supplies `SOURCE_DATE_EPOCH`. The driver looks up each expected image name in Buildx metadata and hashes the corresponding index. A temporary Skopeo policy permits unsigned OCI inputs only under the physical image directory for this run. Skopeo copies the full index to the loopback registry with `--all --preserve-digests`. The reported destination digest must match the saved index. Each `images/S/C/` directory in the run contains the following evidence.

| File | Meaning |
| --- | --- |
| `context.sha256` | Input hashes relative to the curated context, before the secondary ignore file |
| `oci/` | Complete OCI layout with reference `tested` |
| `image.json` | Index digest, Linux amd64 manifest digest, config digest, root filesystem layer IDs, binary hash, revision and epoch |
| `provenance.json` | Original in-toto statement for that executable manifest |
| `go-version.json` | Module identity, compiler, dependencies, checksums and settings from the final executable in `go version -m -json` format |

The driver pulls the executable manifest by digest and extracts `/app` and the CA bundle into a private directory as `app` and `ca.crt`. Both must be nonempty regular files. To repeat the file inspection on an extracted pair, run `go run ./dev/repo inspect "$(go list -m)" S/C DIR`. It returns the executable's Go build information and SHA-256. The security scanner reads that same executable, and the smoke checks use the same manifest.

Direct builds and image inspection check the module, command package, Go toolchain version and target platform. The Linux verification target requires `CGO_ENABLED=0`, `GOAMD64=v1` and an `EM_X86_64` ELF of type `ET_EXEC` without `PT_INTERP` or `PT_DYNAMIC`. Full verification compares the extracted hash with the direct Linux build from the same run. The separate `verify-images` and PR runtime checks ignore previous `out/linux` files. For scan reports, migration inputs, matching notices and operator review see the [handoff guide](../docs/operations/release.md).

The index may vary with attestation timestamps. Compare binary hashes, root filesystems, configs and executable manifests separately when checking reproducibility.

## Recovery and updates

The [verification workflow](../.github/workflows/ci.yml) uses a locked Go cache mount. Protected main can export per-target layers for later PRs. A focused build may use the cache ancestor's timestamp with the actual tested revision label. Runtime-only checks load images by ID and still check the executable, CA bundle, runtime configuration and container behavior. No local image ID supplies release evidence. Full and selected image verification use fresh builders and the tested commit's timestamp without importing PR layer caches.

The driver removes its builder, registry, network and temporary image references on exit. A failed or interrupted run has no release status. Retry with a fresh run directory. If a local process was killed before cleanup, confirm it is gone before removing the empty `out/local/.image-lock` directory. On disposable CI runners, discard the runner after an unclean cancellation.

Review the two pinned base images in the Dockerfile and the auxiliary digests in [images.lock.json](images.lock.json) together. Verify the supported platform manifests and the [Distroless signature](https://github.com/GoogleContainerTools/distroless#how-do-i-verify-distroless-images), run the full checks and rehearse restoring the saved index. Revert incompatible changes as a group. Keep the previous verified image and matching configuration for recovery.
