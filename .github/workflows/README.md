# Repository workflows

[Local setup](../../docs/development/README.md#set-up-the-tools) · [Test ownership](../../tests/README.md#test-ownership) · [Security](../../SECURITY.md)

## Profiles

| Workflow | Triggers | Coverage |
| --- | --- | --- |
| [Repository](ci.yml) · `repository-required` | PRs, merge groups | `changes` filter → `docs` fast path or parallel `static`, `lint`, `audit`, `test` → `repository-required` |
| [Integration](integration.yml) | Push `main`, daily `03:17 UTC`, manual | Trusted `main` `cache`, 8 `just test-integration-shard` jobs, parallel `audit-and-smoke` (`just audit`, online `zizmor --persona=pedantic`, `bash dev/smoke_image.sh`) |

* **Permissions & cache:** Both use `contents: read`. PRs/merge groups only restore caches (`actions/cache/restore`); [`integration.yml`](integration.yml) `cache` warms `.tools/bin`, Go modules, race/static build caches, and `golangci-lint` caches on protected `main` pushes and schedules.
* **`ci.yml` gates:** Strictly `*.md` PRs run `docs` only (Gitleaks history/tree, offline `lychee`, `rumdl`, `typos`; no Go jobs). Merge groups and other PRs require `static` (`just lint-static`, `just check-gen`, `just build-linux`: Gitleaks, EditorConfig, workflow/shell/Python/TOML/Markdown/spelling/YAML-JSON/SQL/Dockerfile/Protobuf lint & format, regeneration, migration/SQL syntax, import boundaries, Linux amd64 builds), `lint` (`just lint-go`), `audit` (`just audit`), and `test` (`just test`). Local history-scan repro: fetch base, set `BASE` to the event base SHA, and run the [`ci.yml`](ci.yml) Gitleaks command on the candidate tree.
* **`integration.yml` shards & smoke:** Concurrency group cancels superseded `push` runs on `main` while preserving scheduled/manual runs. [`check_no_skip.py`](../../dev/check_no_skip.py) dynamically discovers `-tags=integration` packages with zero skips across `adoption-0/4`, `adoption-1/4`, `adoption-2/4`, `adoption-3/4`, `examples-invitations`, `examples-other`, `examples-messaging`, `tests-and-platform`. `audit-and-smoke` runs vulnerability/workflow audits and representative image smoke checks (`dev/smoke_image.sh`).
* **Boundaries:** Keycloak/Chrome require an [explicit provider run](../../tests/authentication/keycloak/README.md). Neither workflow publishes images or deploys a product.

## Merging several reviews

Follow [branches and parallel agents](../../docs/development/contributing.md#branches-and-parallel-agents) for isolated checkouts, shared-index avoidance, and auto-merge.

Verify the merge-group result on the combined revision—a green PR does not cover newer `main` commits or `integration.yml`.

On failure, record **SHA, event, job, and failing command**, reproduce on that revision, inspect the caller, fix or revert coupled changes, and rerun affected checks. Track provider checks, production compatibility, and [handoff](../../docs/operations/release.md) separately.
