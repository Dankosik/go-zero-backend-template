# Repository workflows

[Local setup](../../docs/development/README.md#set-up-the-tools) · [Test ownership](../../tests/README.md#test-ownership) · [Security](../../SECURITY.md)

## Profiles

| Workflow | Runs on | Coverage |
| --- | --- | --- |
| [Repository](ci.yml) · `repository-required` | Pull requests and merge groups | Path classification (`changes`), Markdown-only fast path (`docs`) or parallel `static`, `lint`, `audit` and `test` jobs aggregated by `repository-required` |
| [Integration](integration.yml) | Push to main, daily at 03:17 UTC and manual dispatch | Trusted `main` cache warming (`cache`), eight parallel integration shards via `just test-integration-shard`, plus parallel `audit-and-smoke` (`just audit`, online `zizmor --persona=pedantic` and `bash dev/smoke_image.sh`) |

Both workflows use read-only repository permissions (`contents: read`). Pull requests and merge groups only restore caches (`actions/cache/restore`); the `cache` job in [integration.yml](integration.yml) populates `.tools/bin`, Go module downloads, race/static compiler caches and `golangci-lint` caches on protected `main` pushes and scheduled runs.

Pull requests whose changed files are strictly `*.md` run Gitleaks history/tree scans, offline `lychee` link verification, `rumdl` Markdown lint and `typos` spellchecking without starting Go jobs. Merge groups and all other pull requests run `static` (Gitleaks, EditorConfig, workflow, shell lint/formatting, Python lint/formatting, TOML lint/formatting, Markdown, spelling, YAML/JSON config, SQL lint and Dockerfile lint, Protobuf lint and formatting, regeneration, migration and SQL syntax checks, import boundaries and Linux amd64 builds via `just lint-static`, `just check-gen` and `just build-linux`), `lint` (`just lint-go`), `audit` (`just audit`) and `test` (`just test`) in parallel and require all four in `repository-required`. To reproduce the separate history scan locally, fetch the base revision, set `BASE` to the event base SHA and run the Gitleaks command from [ci.yml](ci.yml) on the same candidate tree.

`Integration` cancels superseded `push` runs on `main` via its workflow concurrency group while preserving scheduled and manually dispatched runs. [check_no_skip.py](../../dev/check_no_skip.py) dynamically discovers every package whose files change under `-tags=integration` and partitions them across `adoption-0/4`, `adoption-1/4`, `adoption-2/4`, `adoption-3/4`, `examples-invitations`, `examples-other`, `examples-messaging` and `tests-and-platform` with zero skipped tests. The separate `audit-and-smoke` job runs vulnerability scans and builds Standalone. Keycloak and Chrome require an [explicit provider run](../../tests/authentication/keycloak/README.md). Neither workflow publishes images or deploys a product.

## Merging several reviews

Give each writer an [isolated checkout](../../docs/development/contributing.md#branches-and-parallel-agents). Avoid editing shared index files (`docs/roadmap.md`, `README.md`, `examples/README.md`) inside parallel feature PRs so independent reviews do not serialize behind merge conflicts; land shared documentation updates in a quick Markdown-only follow-up PR. When merge is authorized, enable auto-merge (`gh pr merge --auto --squash`) instead of waiting synchronously for `repository-required`.

Check the merge group result on the combined revision when using GitHub's merge queue. A successful PR run does not cover subsequent changes to main or the integration suite.

For a failure, record the SHA, event, job and failing command. Reproduce it on that revision, inspect the affected caller and correct or revert the coupled changes. Repeat the affected checks. Track provider verification, production compatibility and [handoff](../../docs/operations/release.md) separately.
