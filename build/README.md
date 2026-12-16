# Image contract

[CI workflow](../.github/workflows/README.md) · [Runtime environments](../deploy/README.md) · [Build and promotion choices](../docs/technology.md#build-and-operations)

Use a shared, multi-stage Dockerfile with explicit service and command inputs. Discover primary commands and workers from the repository layout. Build one independent image per executable and identify it by source revision and immutable digest.

Pin build and runtime images. Match the Go toolchain to local development and CI. Cache module downloads by the dependency manifests, verify checksums and compile without network access once dependencies are ready. Include only required shared packages and the selected service. Keep build credentials out of layers. Verify cross-platform assumptions before advertising a target.

Use a minimal non-root runtime with only required certificates and assets. Keep writable paths explicit, set resource limits for runtime tests and support a bounded termination window. Configuration arrives at deployment. No real secrets or demonstration identities belong in the image.

Build every discovered command. Run health, request, resource-limit and shutdown checks against the actual built digest. Scan that digest before promotion. Preserve the previous image and its configuration for rollback. The [previous Dockerfile](https://github.com/Dankosik/go-backend-template/blob/062751a95e456bb9162ee07db9517a3b5539201c/build/Dockerfile) is a starting point for the implementation.
