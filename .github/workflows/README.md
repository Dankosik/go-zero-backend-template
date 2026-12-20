# Repository verification

[Development](../../docs/development/README.md) · [Verification](../../tests/repository.md) · [Image contract](../../build/README.md) · [Release candidates](../../docs/operations/release.md)

## Required gate

Pull requests optimize for minimal Ready-to-Merged latency and high parallel throughput across concurrent agents. Verification is split into three decoupled tiers so heavy integration, clean-room distribution bootstrap, vulnerability scans and transfer rehearsals run asynchronously after merge or at release time instead of blocking every PR.

| Tier | Workflow | Trigger | Blocking | Target scope and latency |
| --- | --- | --- | --- | --- |
| **1. PR gate** | [Repository](ci.yml) | `pull_request`, `merge_group` | Yes (`repository-required`) | Composable diff + Go import-graph checks on one runner (~15–90s warm; ~10s secrets-only on drafts) |
| **2A. Main guard** | [Main guard](main-guard.yml) | `push` to `main`, manual | Post-merge guard | Coalesced range secrets, full `go build`, import boundaries, `go test -race ./...`, 1-pass `tests/contract`, compact cache refresh & pruning, automated `git bisect` + revert PR on red (~45–60s warm) |
| **2B. Main deep** | [Main deep](main-deep.yml) | `push` to `main`, daily `03:34 UTC`, manual | Post-merge / nightly | Coalesced parallel jobs (`data-integration`, sharded `messaging-core` + `messaging-exports`, `product-adoption`, `images-security`) selected by range diff (~5–8m parallel) |
| **3. Release gate** | [Offline candidate](candidate.yml) | Manual dispatch on `main` | Yes (for releases) | Cold uncached full build, SBOM/Grype/OSV/govulncheck/notices, OCI graph verification, Skopeo dual-registry rehearsal and Cosign test-only seal |

## Profiles

The template and exported products share [dev/pr_gate.py](../../dev/pr_gate.py). It validates the merge parents and checkout, then selects checks for the repository mode and each changed path, including deletions. The workflow installs locked `mise` tools and restores read-only caches for the combined plan on one runner. Draft PRs run `secrets` only until marked ready (`ready_for_review`).

| Check flag | Triggering inputs | Blocking risk covered |
| --- | --- | --- |
| `secrets` | Always on (including Draft PRs) | Irreversible credential exposure in public Git history |
| `docs` | Any `*.md` change (including `README.md`, `docs/architecture/messaging/*.md`, product guides) | Broken local links, fragments or whitespace issues without exporting a project |
| `policy` | `dev/policy/exceptions.json` | The [policy reader](../../dev/security.py) checks this repository's exception fields, scope and expiration. Scanner runs still decide whether a finding matches an exception. |
| `workflows` | `.github/**`, `dev/*.sh`, `justfile`, `dev/*.just`, `mise.toml`, `mise.lock` | Broken workflows, Actions security regressions (`zizmor`), shell defects or lock drift |
| `python_checks` | `dev/*.py`, `tests/verification/**`, `tests/compatibility/*.py` (template) | Verification harness and policy regressions |
| `go` | `*.go`, `go.mod`, `go.sum`, `dev/tools/go.*`, `.golangci.yml`, `service.profile` | Broken compilation for all agents (`go build ./...`), cross-service import violations, lint (`golangci-lint` with `govet`) on touched packages + build tags, data races/regressions (`go test -race`) across affected packages and transitive reverse importers, plus `osv-scanner` lockfile audit when module files change |
| `contracts` | `api/**`, `buf.yaml`, `service.profile`, `dev/templates/**`, `dev/generator/**`, `tests/compatibility/**` | Breaking Protobuf/event/HTTP contracts (`buf lint`, `buf breaking`) and uncommitted codegen drift (`just generate`) |
| `migrations` | `*/migrations/*.sql`, `postgres.json`, `verify.sql`, `dev/migrations.py`, `dev/migrate/**` | Rewritten applied SQL history or unsafe DDL (`Squawk` PG18 lint) |
| `process_contracts` | `services/**` (non-doc/non-smoke/non-migration), `api/**`, `internal/gen/**`, `internal/platform/{web,peer,local}/**`, `tests/contract/**`, `dev/policy/contract-tests.txt` (template) | The instrumented `-race` pass must include every required wire protocol, peer failure and graceful drain case. |
| `docker` | `build/Dockerfile`, `build/docker-bake.hcl`, `build/images.lock.json`, `.dockerignore`, `deploy/compose.yaml`, `services/*/etc/*.yaml`, `services/*/smoke/**`, `internal/probe/**`, `dev/internal/probe/**`, `dev/{images,smoke}.sh`, product store inputs below | Broken container build, config or runtime smoke probes for affected targets and peers |

The gate combines requirements per path and runs each phase once. An unrecognized input or an empty comparison selects full Go race tests. Adding a README or a scoped Go edit keeps that coverage. A README alone runs secrets and docs. Markdown under a workflow or verification directory also keeps that directory's checks.

The starter's `deploy/postgres.sql` provisions a fresh database. Service-owned SQL history has a separate migration check. Changes to the bootstrap script or `deploy/valkey.conf` keep full Go tests. In the starter, [Data integration](../../tests/data.md) exercises the actual stores after merge. In products these shared inputs also select runtime smoke for all targets. A command must consume the store for smoke to run its setup. An unused store has no runtime coverage.

Changes to `dev/policy/data-tests.txt` and `dev/policy/messaging-tests.txt` keep full Go tests on PRs. [Main deep](main-deep.yml) enforces the named cases after merge in `data-integration` or both Messaging shards. Products omit these inventories, the process inventory and Main deep. A passing Go run alone establishes no store or integration results.

Run `just pr-fast` locally to execute the same composable checks against `origin/main` before pushing. For full local or manual verification, `just pr BASE_SHA` and `workflow_dispatch` on [ci.yml](ci.yml) remain available.

### Docker checks

On PRs with the `docker` flag, [dev/pr_gate.py](../../dev/pr_gate.py) runs [dev/images.sh](../../dev/images.sh) in `runtime` mode for only the affected targets, their peers and reverse consumers, importing warm BuildKit layers from `docker-bake-v2-` (published solely by protected `main-deep`). PR container checks verify platform, binary inspection, CA bundle and container smoke behavior without running Syft, Grype, Skopeo registry transfer or Cosign signing. Full image scans, SBOM generation and transfer rehearsals run asynchronously in [Main deep](main-deep.yml) (`images-security`) and cold in [Offline candidate](candidate.yml).

### Full runs

Post-merge [Main deep](main-deep.yml) coalesces bursts on `main` (1 running + 1 pending) and fans out up to five parallel runners based on files changed since the last green deep run (or all suites on daily `03:34 UTC` schedule / manual dispatch):

* `data-integration`: PostgreSQL and Valkey suite ([dev/policy/data-tests.txt](../../dev/policy/data-tests.txt)) plus migration checks.
* `messaging-core` and `messaging-exports`: exact disjoint partition of [dev/policy/messaging-tests.txt](../../dev/policy/messaging-tests.txt) via `REPO_MESSAGING_SHARD=core|exports`, isolating timing-sensitive broker/fault suites in parallel with multi-product exports and six-image smoke tests.
* `product-adoption`: isolated clean-room export and bootstrap (`just verify-product`).
* `images-security`: full multi-tag `golangci-lint` sweep (`plain`, `foundation`, `smoke`, `data`, `messaging`), `just security`, `just verify-images` and single-entry `docker-bake-v2-` cache refresh.

## Merging several reviews

On a personal repository (where GitHub Merge Queue is unavailable), keep `repository-required` enforced on `main` with `strict_required_status_checks_policy: false`, `allow_auto_merge: true`, squash merges and automatic branch deletion. Independent PRs verify in parallel and merge immediately without invalidating or cancelling each other.

If two PRs merge without a Git textual conflict and introduce a semantic break on `main`, [Main guard](main-guard.yml) detects it within ~45–60 seconds, runs automated `git bisect` across `last_green..HEAD` ([dev/main_guard.py](../../dev/main_guard.py)) and opens an idempotent `auto-revert/*` PR naming the exact breaking squash commit. When moving to a GitHub Organization (or if semantic-conflict reverts exceed ~2–3% at >30 PRs/hour), enable GitHub Merge Queue with batching (`merge_group` is already wired in [ci.yml](ci.yml)).

[dev/merge_queue.py](../../dev/merge_queue.py) remains available for manual serialized integration when desired.

## Caches and trust boundaries

PR runs are strictly read-only (`contents: read`) and never publish caches. Protected `main` runs refresh compact caches with `restore-keys` prefix fallbacks and automatically prune old entries so repository cache usage stays well below the 10 GiB limit:

| Prefix | Contents | Publisher | Retention |
| --- | --- | --- | --- |
| `go-mod-v2-` | Verified Go module proxy (`~/go-proxy`) | `main-guard` | 2 newest |
| `go-pr-cache-v2-` | Compact Go build/race cache (`~/.cache/go-build`) | `main-guard` | 2 newest |
| `tools-bin-v2-` | Pinned `.tools/bin` (`goctl`, `protoc-gen-*`, `squawk`, `nats*`, `govulncheck`, `go-licenses`, `skopeo`) | `main-guard` | 2 newest |
| `docker-bake-v2-` | Per-target BuildKit layers | `main-deep` (`images-security`) | 1 newest |

To recover from a suspect cache, delete the affected prefix entries from GitHub Actions caches and dispatch `main-guard` or `main-deep`.

## Candidate

The [manual candidate workflow](candidate.yml) accepts a service/command, a version and a distinct baseline on protected `main`. It runs cold uncached verification without importing PR caches, seals an offline test-only archive and uploads it for independent release review. No workflow deploys a service.
