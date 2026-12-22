# Repository workflows

[Local setup](../../docs/development/README.md#set-up-the-tools) · [Test ownership](../../tests/README.md#test-ownership) · [Security](../../SECURITY.md)

## Profiles

| Workflow | Runs on | Coverage |
| --- | --- | --- |
| [Repository](ci.yml) · `repository-required` | Pull requests and merge groups | Gitleaks over the changed history, `just tools` and `just check` |
| [Integration](integration.yml) | Push to main, daily at 03:17 UTC and manual dispatch | `just tools`, `just test-integration`, `just audit` and `bash dev/smoke_image.sh` |

Both workflows use read-only repository permissions. The [Just recipes](../../justfile) define the local equivalents. The Docker-free check covers workflow, shell, Python and Dockerfile lint, secrets in the checkout, Markdown links, Protobuf lint and formatting, regeneration, migration and platform SQL inputs, import boundaries, Go checks, native and Linux amd64 builds and race tests. To reproduce the separate history scan, fetch the base revision, set `BASE` to the event base SHA and run the Gitleaks command from [ci.yml](ci.yml) on the same candidate tree.

Integration exercises disposable dependencies with prebuilt binaries. The separate image smoke builds Standalone. Keycloak and Chrome require an [explicit provider run](../../tests/authentication/keycloak/README.md). Neither workflow publishes images or deploys a product.

## Merging several reviews

Give each writer an [isolated checkout](../../docs/development/contributing.md#branches-and-parallel-agents). Check the merge group result on the combined revision when using GitHub's merge queue. A successful PR run does not cover subsequent changes to main or the integration suite.

For a failure, record the SHA, event, job and failing command. Reproduce it on that revision, inspect the affected caller and correct or revert the coupled changes. Repeat the affected checks. Track provider verification, production compatibility and [handoff](../../docs/operations/release.md) separately.
