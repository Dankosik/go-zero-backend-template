# Repository verification

[Development](../../docs/development/README.md) · [Verification](../../tests/repository.md) · [Image contract](../../build/README.md) · [Release candidates](../../docs/operations/release.md)

## Required gate

The [repository workflow](ci.yml) starts one read-only Linux job per opened, reopened or synchronized PR. A newer revision cancels the previous run for that PR. Pushes to working branches alone and metadata edits do not trigger checks. After retargeting a PR, reopen it or push the updated branch. A draft receives the same checks. Keep the required status strict and avoid workflow path filters.

| Event | Status | Tested revision and baseline |
| --- | --- | --- |
| PR into main | `repository-required` | GitHub merge commit with the expected base and contributor head as parents |
| PR into another branch | `branch-verification` | Same policy against its own base |
| Merge group | `repository-required` | Group head against group base |
| Main push | `main-integrity` | Exact after revision against before. A created root uses full history |
| Main push, template only | [`main-health`](health.yml) | Build and ordinary tests since the previous successful health run. Intermediate pending runs can coalesce. |
| Manual | `manual-verification` | Full verification of the selected revision against a supplied ancestor |
| Nightly | `nightly-verification` | Protected main against its most recent successful nightly or manual main run |

## Profiles

The [shared verifier](../../dev/verify.py) validates mode and provenance. Products run full PR checks without loading the template's [planner](../../dev/template_checks.py). In the template the planner checks every entry in the local Git diff from event base to tested tree with rename detection disabled. All profiles check the revision, complete history, contributor commit range and checkout for secrets. A missing baseline, unexpected merge parents or failed comparison blocks the check. Main pushes stop after integrity verification. Keep every pushed range.

Select the profile before installing tools. Template integrity uses only locked Gitleaks and jq. Prose also uses locked Lychee. Markdown edits check whitespace, local links and fragments across the repository, including links from untouched files and both product guides. Full, generation and image profiles verify a fresh export. Other profiles check the guides against their destination paths without installing the generator. Remote URLs are outside this check. Select one profile per diff. Approved prose can accompany one other kind of change.

| Profile | Eligible inputs | Required work |
| --- | --- | --- |
| `docs` | Regular added or modified files on the approved list, with no possible Go embed or overlap with the export | The shared checks above. Treat both product guide destinations and their template sources as distribution paths. |
| `data` | Notes fixture migration SQL alone or with approved prose | Check the immutable SQL prefix against the actual base, lint migrations and run the entire named [data suite](../../tests/data.md), including upgrades and recovery. Mixed executable edits require full verification. |
| `service` | Active handwritten Go in a [known service package](../../dev/policy/service-tests.json), including a new test | Check the code, run the ordinary and race suites and exercise both process builds. Test-only edits omit the separate build. The contents of a test body never determine race coverage. |
| `contracts` | Registered HTTP or RPC sources, their owned bindings and matching profile digest updates | Run source checks, strict schema lint, ownership, two clean renders, comparison against the exact base, mixed versions and public operations. |
| `generation` | Service templates outside the Data and Messaging paths, including the ticker worker template | Add race, instrumented processes, adoption and isolated API and worker exports to the contracts checks. |
| `images` | Stateless mounted settings, service probes or Compose | Exercise real images for the affected groups and their peers. Include dependent callers of a changed provider. Shared inputs add a generated worker. See [Docker checks](#docker-checks). |
| `full` | All product PRs, mixed kinds, platform or module edits, toolchain, CI, security, release and distribution inputs, ownership changes, unclassified or empty diffs, deletions, renames and modes | Check all sources, dependencies, tests, contracts, image identities, scans and evidence. Template checks include independent product bootstrap and transfer rehearsal. |

Full verification takes precedence for other Data and Messaging paths. This includes service and Messaging fixture SQL, event sources and bindings, durable worker templates, changes to roles or feature selections, adapters, shared web and local runtime code, module files, generator Go code, API templates and shared image build inputs. Require both the [Data suite](../../tests/data.md) and [Messaging inventory](../../dev/policy/messaging-tests.txt).

Focused Go edits require formatting, inventory, ordinary named tests, import boundaries, process checks and vet and lint of touched packages. Test-only service changes compile in the test builds. Other focused Go changes also build the module. Validate smoke files with their own tag and confirm static Linux probe activity. Full verification checks activity even when the diff also includes a workflow. A failed Git comparison or untrusted revision stops selection.

### Docker checks

Stateless mounted settings, service probes and Compose use the runtime path. It checks the platform, executable, CA bundle and container behavior by local image ID. Dockerfile, ignore and Bake edits require full verification, including registry transfer, scans, worker adoption and the data image. Smoke Go edits keep the common code checks. Mounted configuration keeps image checks without a redundant native module build. A focused result cannot authorize a release.

For a focused Compose change, use Go to generate the worker in the temporary guide export and reuse the template's disposable builder. Skip goctl and the Protobuf plugins for this step. Scanned builds still install the audit tools. The independent clean installation and offline API and worker checks belong to generation and full verification. The [image driver](../../dev/images.sh) prepares its database alongside a focused scanned build and waits for success before the first scan.

Focused jobs can restore public BuildKit layers from protected main. Each platform and command has its own local cache index. Bake evaluates current build instructions and curated contexts on every run, even on a cache hit. The workflow never treats an image tag or cache key as proof of the executable. On a miss, build from the pinned base images. Only a successful protected main full run can publish a new cache. Full checks, independent adoption and candidates never import these layers. To recover from a suspect cache, delete the affected `docker-ci-v1-` entries and rerun. Disable the layer lookup and save steps together to stop reuse.

The cache carries its source revision. A focused batch can reuse that ancestor's commit time as `SOURCE_DATE_EPOCH` to avoid invalidating build steps on a configuration-only edit. Keep the revision label bound to the checkout under test. Missing indexes or unrelated history use a fresh build. Full verification and release candidates always use the tested commit's timestamp.

Read the reason, tested revision, phases and first failure in the job summary. After `mise install --locked`, use `just verify-change BASE_SHA` to reproduce selection, or `just pr BASE_SHA` to force full verification including documentation. Use the original merge commit and its actual base. Local secret scans end at the tested commit. A hosted PR scans through the contributor head and checks out the merge result. Only the original event reproduces both inputs exactly.

## Background verification and recovery

Each push keeps its integrity check. Main health has one running check and one pending slot. A newer pending run replaces the older pending one. The next check compares the entire range since the last successful health run so a later documentation push covers preceding code changes. A prose-only range skips compilation. Without an available ancestor, build the whole module and run all named ordinary tests. Health cannot advance the nightly baseline or produce a release receipt.

Only the template's `service` profile and main health read the smaller `go-service-v1-` compiler cache. On a miss, protected main health runs the service test suites, including race and both process builds, then saves the compiler cache on success. A warm health check runs ordinary tests. PRs run all selected tests on hits and misses and never publish this cache. To recover, delete the affected key. The next protected health check with a build will repopulate it.

On a regression stop normal integration and candidate preparation. Reproduce the failing range and restore full selection if a focused check missed the defect. Revert the affected change or submit a repair through the strict PR check. Preserve applied SQL and repair it with a later migration. Verify the repaired tip in full before resuming.

After installation or lost run history, run **Repository** manually on protected main with a known, distinct ancestor SHA. A successful full run seeds the schedule. At 03:34 UTC the workflow checks the latest successful manual and scheduled runs on main using read-only Actions metadata. If the revision is unchanged it skips the full build. On Tuesday an unchanged revision still receives the source and advisory audit. A changed revision receives the full check, including fresh scans. A missing baseline or unrelated history requires another successful manual run with a reviewed baseline.

Inspect `out/reports/inputs.json`, `checks.json` and the applicable rehearsal for a complete run. Scanned reports expire after seven days on PRs and 30 days otherwise. Fast runs write a summary only. Rerun a failed attempt from its original revision. Investigate missed defects before preparing candidates and require a fresh successful full verification of the repair. For a selection defect, route PRs to full until corrected. Revert the workflow, driver and policy together to restore the prior gate.

### Full runs

The template runs the [Data](../../dev/policy/data-tests.txt) and [Messaging](../../dev/policy/messaging-tests.txt) inventories in separate phases after contract comparison. To repeat just Messaging on a committed template with the locked tools and local Docker, run `just messaging`. The [installer](../../dev/tools.sh) builds the pinned NATS server and CLI in `.tools/bin`. Full verification records their versions and hashes. The ordinary and race suites remain independent of Docker.

Each Messaging entry names a package and a test or subtest. Explicit package selection reaches disposable services under `testdata` that a Go wildcard skips. Packages run serially to isolate the timing of process faults and lock deadlines. Required cases need a run, a successful result and a passing package. The [verification controls](../../tests/compatibility/test_checks.py) remove a required observation, skip it, fail it and substitute a different package. The [release reader](../../dev/evidence.py) checks the inventories and the base, tested commit, tree, run and attempt. A failed or partial run cannot supply candidate evidence. Neither main integrity nor main health runs these disposable exercises.

The contract check compares the owner SQL sequence and modes against the base. The [migration policy](../../dev/migrations.py) verifies the Squawk binary and lints the Up statements with the configured session timeouts, PostgreSQL version and transaction mode. The full template run exercises real DDL, contention, recovery and a populated upgrade. An application digest and the corresponding schema package must agree before the verifier accepts their handoff. The [policy controls](../../tests/integration/policy_test.go) require the correct selection and reject missing tests, skips and unavailable mandatory infrastructure. A full run checks the Linux migration binary and its license notices when the tool is installed. The data image probe verifies the packaged manifest digest before running its job.

PRs, scheduled checks, products, local verification and candidates use a single verification runner. A manual `parallel` request first checks the distribution on the exact revision without running checkout code. The template can overlap a second cold adoption runner. A product stays serial. The schedule uses one metadata job to select the base. An unchanged revision supplies no new full receipt. Tuesday's advisory-only result uses the `audit-` artifact prefix.

Only the scanned inputs and product receipt travel to the template runner. It requires the isolated job to complete successfully in this attempt before downloading that attempt's receipt. The wait is bounded to 40 minutes. A missing, failed, cancelled or skipped producer blocks the result. The receiver checks the repository, workflow, tested tree, comparison, policy, run, attempt and exact product targets before the [evidence verifier](../../dev/evidence.py) accepts the complete plan, tests, OCI graph and binary hashes. Rerun **all jobs** for a fresh attempt. Only template runs and explicit candidates rehearse transfer with temporary keys. A saved `checks.json` alone cannot establish successful rehearsal or upload.

Only successful serial full template checks on protected main can populate the public module downloads and the `go-build-v1-` compiler cache for broader profiles. OS, architecture, tool pins and module inputs select exact keys. The Go proxy verifies downloaded archives. Test suites still use `-count=1`. The isolated product and candidate workflows do not restore these caches. Never put credentials or private inputs there. Delete a suspect cache from Actions and rerun full verification. Check the restore and save steps for timing, cache sizes and hits.

Compare the timed subcommands in the logs and sum job intervals separately from elapsed workflow time. On a selection regression, route the affected inputs back to full. Use a serial manual run to diagnose parallel verification. Restore the workflow, driver, product and scanner policy together for a complete rollback.

## Merging several reviews

Prefer a [GitHub merge queue](https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/configuring-pull-request-merges/managing-a-merge-queue) on eligible organization repositories. On a personal repository keep strict checks enabled. Use one maintainer to integrate work. Agents push substantive revisions and leave base refreshes to that maintainer. From a trusted checkout inspect `gh pr list --json number,headRefOid`. Pass only independently mergeable, reviewed heads to the [local queue](../../dev/merge_queue.py) in priority order.

```sh
python3 -I dev/merge_queue.py "$FIRST_NUMBER@$FIRST_SHA" "$SECOND_NUMBER@$SECOND_SHA"
```

This command updates and squash-merges live PRs. It prefers current green heads and refreshes one stale branch at a time against the live main ref. It verifies both update parents and pins the expected head on each write. Conflicts, missing approvals, failed checks and unexpected revisions are set aside. Other independent heads continue. The command exits unsuccessfully if any were set aside. A failed main check, timeout or ambiguous write stops the queue. Inspect the actual branch, PR and checks before resuming. Ctrl-C leaves unsubmitted work alone. Already submitted writes may complete. Never run this command from a contributor checkout or a workflow.

Keep dependent changes out of that list. When they share a rollback unit, review the constituent commits and submit their combined tip as one PR against current main. Review conflict resolutions and check the whole diff. Otherwise land prerequisites first. Never wait for unrelated PRs to fill a batch.

## Hosting controls

After a verified hosted run, require `repository-required` from GitHub Actions on the protected default branch. Require an up-to-date branch or a merge queue. Retain owner review for workflow, tool, release and exception changes. Use an independent reviewer when the hosting team can supply one. Keep write tokens, private dependencies, persistent runners, production networks and deployment environments out of pull requests. Never execute fork code in a privileged `pull_request_target` or `workflow_run` job.

Review the [Renovate settings](../renovate.json) and explicitly enable the updater for your organization. All Go cache keys include [the tool manifest](../../dev/tools/go.mod) and [sums](../../dev/tools/go.sum). Review the four tool directives and indirect x/net and OpenTelemetry updates alongside the runtime graph. Check custom image locks and CLI download hashes separately. Reproduce the clean installation and inspect the generation diff after a pin changes. Automation cannot install repository protection or authorize a release for a copied project.

## Candidate

The [manual candidate workflow](candidate.yml) accepts a service/command, a version and a distinct baseline on protected main. It reruns verification, signs and verifies a local rehearsal, and uploads a short-lived archive. It has read-only repository access. A release authority must independently authorize the tested digest and evidence before publication. No workflow deploys a service.
