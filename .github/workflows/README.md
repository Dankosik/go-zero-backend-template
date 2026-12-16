# CI and delivery design

[Project overview](../../README.md) · [Verification plan](../../tests/README.md) · [Images](../../build/README.md)

This directory contains a specification only. No workflow runs yet.

Use the same pinned tools and Just tasks locally and in GitHub Actions. Keep ordinary Go builds and unit tests independent of the task runner. Verify pull requests against their real base and capture the tested merge revision. A first push without a previous revision needs an explicit bootstrap path. Comparing an established project only with itself would hide breaking changes.

| Stage | Required evidence |
| --- | --- |
| Source and tooling | Formatting, go vet, golangci-lint, ShellCheck, actionlint, zizmor, Gitleaks CLI, go-licenses, module integrity, clean dependency manifests and architecture checks. |
| Behavior | Fresh unit tests, race detector, named case results, failures and explicit skips. |
| Contracts | Regenerated output matches committed files. Review HTTP behavior, Protobuf compatibility, event fixtures and migration history against the baseline. |
| Infrastructure | Disposable PostgreSQL, Valkey and JetStream checks for selected profiles. Include rollback, replay, permissions and recovery. Test Redis separately before claiming compatibility. |
| Generator | A clean product builds and tests. Component preview leaves edited logic untouched. Regeneration is repeatable and conflicts are safe. |
| Images | Build every executable and exercise limits and shutdown on the actual digest. Run govulncheck and OSV-Scanner on source inputs. Produce a Syft SBOM and scan it with Grype under the [release policy](../../docs/technology.md#build-and-operations). |
| Compatibility | Exercise supported old and new clients, servers, persisted state and queued messages, including rollback. |
| Evidence | Record source and base revisions, tool versions, test inventory, image digests, exact checks and retry attempt. Redact diagnostics. |

Use read-only permissions for validation, pin actions to full commit SHAs and isolate untrusted changes from publishing credentials. Configure CODEOWNERS and Renovate updates when maintainers and package scopes are known. Shared infrastructure changes must exercise every affected consumer.

Publish images only through a separately authorized release workflow. Promote the tested digest, verify signatures and retain the SBOM and provenance under [ADR 007](../../docs/decisions/007-release.md). A product supplies its registry, deployment target, secrets, approval rules and rollback authority. A successful CI run alone is no evidence of deployment.

Reuse the approach in the [original CI workflow](https://github.com/Dankosik/go-backend-template/blob/062751a95e456bb9162ee07db9517a3b5539201c/.github/workflows/ci.yml) and [PR tasks](https://github.com/Dankosik/go-backend-template/blob/062751a95e456bb9162ee07db9517a3b5539201c/justfile). Review every check against the new service layout and go-zero lifecycle.
