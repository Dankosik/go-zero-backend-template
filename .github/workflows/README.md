# CI and delivery design

[Project overview](../../README.md) · [Verification plan](../../tests/README.md) · [Images](../../build/README.md)

This directory contains a specification only. No workflow runs yet.

Use the same pinned tools and Just tasks locally and in GitHub Actions. Keep ordinary Go builds and unit tests independent of the task runner. Verify pull requests against their real base and capture the tested merge revision. A first push without a previous revision needs an explicit bootstrap path. Comparing an established project only with itself would hide breaking changes.

| Stage | Required evidence |
| --- | --- |
| Source and tooling | Formatting, go vet, golangci-lint, ShellCheck, actionlint, module integrity, clean dependency manifests and architecture checks. |
| Behavior | Fresh unit tests, race detector, named case results, failures and explicit skips. |
| Contracts | Regenerated output matches committed files. Review HTTP behavior, Protobuf compatibility, event fixtures and migration history against the baseline. |
| Infrastructure | Disposable PostgreSQL, Redis and JetStream checks for selected profiles. Include rollback, replay, permissions and recovery. |
| Generator | A clean product builds and tests. Component preview leaves edited logic untouched. Regeneration is repeatable and conflicts are safe. |
| Images | Build every executable, exercise the actual images with runtime limits and clean shutdown, scan dependencies with govulncheck and images with Trivy. |
| Compatibility | Exercise supported old and new clients, servers, persisted state and queued messages, including rollback. |
| Evidence | Record source and base revisions, tool versions, test inventory, image digests, exact checks and retry attempt. Redact diagnostics. |

Use read-only permissions for validation, pin actions and isolate untrusted changes from publishing credentials. Configure CODEOWNERS and dependency updates when maintainers and package scopes are known. Shared infrastructure changes must exercise every affected consumer.

Publish images only through a separately authorized release workflow. Promote the tested digest and record provenance. A product supplies its registry, deployment target, secrets, approval rules and rollback authority. A successful CI run alone is no evidence of deployment.

Reuse the approach in the [original CI workflow](https://github.com/Dankosik/go-backend-template/blob/062751a95e456bb9162ee07db9517a3b5539201c/.github/workflows/ci.yml) and [PR tasks](https://github.com/Dankosik/go-backend-template/blob/062751a95e456bb9162ee07db9517a3b5539201c/justfile). Review every check against the new service layout and go-zero lifecycle.
