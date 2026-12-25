# ADR 010 — Single parameterized non-root container build

## Decision

Build every Go executable in the repository—or in an adopting product—through a single multi-stage Dockerfile parameterized by the target main package.

* **Hardened static runtime:** Match the builder toolchain to the module Go version, verify dependencies before offline compilation, disable CGO, run as an unprivileged non-root user, and expose the compiled binary directly as the entrypoint with empty default command arguments so callers pass explicit flags at launch.
* **Externalized runtime inputs:** Keep configuration files, TLS certificates, secrets, approval files, and test fixtures outside the build context and container image; mount them read-only at runtime. Embed versioned SQL migrations and schema verification checks into the migrator executable at build time as part of the release code so migrations travel with the binary they match.
* **One Dockerfile per product:** Adopting products carry the same parameterized Dockerfile across APIs, workers, migrators, and recovery tools without maintaining per-service container definitions.

## Consequences

* Launching any container requires explicit runtime flags and mounts rather than hidden defaults baked into images.
* The template builds and smoke-tests representative commands only; image registries, SBOM generation, vulnerability scanning, cryptographic signing, third-party license notices, and deployment rollouts remain the adopting product's and infrastructure owner's responsibility ([ADR 007](007-release.md)).
