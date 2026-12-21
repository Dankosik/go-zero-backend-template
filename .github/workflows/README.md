# Repository verification

[Development](../../docs/development/README.md) · [Acceptance tests](../../tests/repository.md) · [Image contract](../../build/README.md) · [Backend handoff](../../docs/operations/release.md)

## Required gate

| Workflow | Trigger | Scope |
| --- | --- | --- |
| [Repository](ci.yml) | Pull request or merge group | `repository-required` on main, `branch-verification` for PRs targeting another branch. Draft PRs check secrets until marked ready. |
| [Main guard](main-guard.yml) | Push to main or manual | Since the last successful guard, scan secrets and run the build, import boundaries, race tests and instrumented process cases. A Markdown-only range takes the documentation route. |
| [Main deep](main-deep.yml) | Push to main, daily at 03:34 UTC or manual | Integration tests, security scans and images selected by the range since the last successful deep run. Scheduled and forced runs select every suite. |
| [Repository](ci.yml) | Manual dispatch with an earlier full commit SHA as `base` | `manual-verification` runs the complete gate on one runner and uploads the check reports on success. |

## Profiles

[The PR selector](../../dev/pr_gate.py) validates the checkout, base and PR merge parents. It combines requirements from **every** path, including deletions, then installs the locked tools for that plan and runs each selected phase once. An unknown input or an empty comparison requires full Go race tests. A README change keeps all checks selected by the other files. Ordinary documentation alone requires secrets and local link checks.

| Check | Typical inputs | What runs |
| --- | --- | --- |
| `secrets` | Every comparison | Git history and checkout scan. The dirty local command scans only the working tree. |
| `docs` | Markdown | Whitespace check and offline links including fragments. Markdown under a workflow or verification directory also keeps that directory's checks. |
| `policy` | `dev/policy/exceptions.json` | [Exception scope and expiry](../../dev/security.py). The scanner decides whether a finding matches an exception. |
| `workflows` | `.github/**`, shell scripts, Just recipes, mise files | Actionlint, Zizmor, ShellCheck, Just formatting and lock validation on mise changes |
| `python_checks` | Verification and compatibility scripts | Gate selection, named cases, smoke events and report checks |
| `go` | Go files, module manifests, Go lint config, service test requirements | Build, command inventory, import boundaries, lint under affected tags and race tests of affected packages and reverse importers. Go deletions select full race tests. Committed module changes also run the lockfile audit. |
| `contracts` | API and binding sources including the Messaging example, service commands, Buf configuration, binding tools and compatibility checks | Schema lint and binding freshness. Committed changes also compare contract history and the discovered command inventory. |
| `migrations` | Migration SQL, PostgreSQL service metadata and migration tooling | SQL prefix and migration safety checks |
| `process_contracts` | Service code, contracts, HTTP and peer platform packages, the two-client adoption example, process tests and their policy | Instrumented process tests with [required case names](../../dev/policy/contract-tests.txt) |
| `docker` | Build and image inputs, Compose, service configuration and smoke probes | Runtime checks for the selected command group |

For a clean local comparison, inspect `python3 -IB dev/pr_gate.py plan BASE_SHA` and run `just verify-change BASE_SHA`. Use `just pr-fast` during editing. It defaults to `origin/main` and includes untracked files. Commit the changes to check their Git history.

The PR gate keeps full Go tests for the PostgreSQL bootstrap script, Valkey configuration and Data or Messaging inventories. [Main deep](main-deep.yml) uses real stores and requires the named cases after merge. The PostgreSQL bootstrap also feeds the Messaging tests. A service migration has its own history check.

The Go step also runs [Booking](../../tests/adoption/testdata/booking/README.md) with disposable PostgreSQL when the example, its authentication, storage or HTTP dependencies, the database fixture, module files or the required inventory change. It checks the same named cases as the Messaging suite. The explicit package matters because Go omits directories named `testdata` from `./...`.

### Docker checks

The PR gate calls [the image driver](../../dev/images.sh) in `runtime` mode. It includes the changed targets, consumers, commands sharing the owner's PostgreSQL database and required peers. A shared build input or an unrecognized target selects all commands. These checks cover platform, binary identity, CA certificates and container smoke behavior. The full image checks add SBOMs, vulnerability scans, provenance, notices and verification against the tested checkout.

### Full runs

Use `just pr BASE_SHA` for the same stages as manual verification. Both run all named Data and Messaging cases, source and contract checks, security scans and image verification. Review [the complete run](../../tests/repository.md#evidence-boundaries) separately from the PR status. No workflow deploys a service.

Main deep runs its selected work in parallel.

* `data-integration` runs [the PostgreSQL and Valkey cases](../../dev/policy/data-tests.txt) and compares migrations when a baseline is available.
* `messaging-core` and `messaging-integration` partition [the Messaging inventory](../../dev/policy/messaging-tests.txt) by package. The integration shard runs `tests/adoption` and `tests/integration`. The core shard runs all remaining packages, including explicit paths under `testdata`. Each uses a fresh scratch directory and passes its shard name to `python3 -IB dev/verify.py test messaging`. The full command omits the shard name.
* `images-security` lints ordinary, foundation, smoke, data and messaging builds separately and runs `just security` and `just verify-images`.

## Merging several reviews

The required check covers the tested merge tree. Independent merges can still interact on main. The [main guard](../../dev/main_guard.py) searches the first-parent range after a failing build or test step and can propose an `auto-revert/*` PR on protected main. Inspect the failed assertion and reproduce it before merging a revert. A bisect that exercises only build and ordinary race tests may miss a process-only failure.

The workflow accepts merge groups. [The maintainer command](../../dev/merge_queue.py) is also available for manual serialized integration.

## Caches and trust boundaries

PR runs have read-only permissions and never publish caches. Protected main jobs publish the following caches and prune older entries.

| Prefix | Contents | Publisher | Retention |
| --- | --- | --- | --- |
| `go-mod-v2-` | Verified Go module proxy (`~/go-proxy`) | `main-guard` | 2 newest |
| `go-pr-cache-v2-` | Compact Go build/race cache (`~/.cache/go-build`) | `main-guard` | 2 newest |
| `tools-bin-v2-` | Pinned `.tools/bin` (`goctl`, `protoc-gen-*`, `squawk`, `nats*`, `govulncheck`, `go-licenses`, `skopeo`) | `main-guard` | 2 newest |
| `docker-bake-v2-` | Per-target BuildKit layers | `main-deep` (`images-security`) | 1 newest |

To recover from a suspect cache, delete the affected prefix entries from GitHub Actions caches and dispatch `main-guard` or `main-deep`.
