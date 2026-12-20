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
| Manual | `manual-verification` | Full verification of the selected revision against a supplied ancestor |
| Nightly | `nightly-verification` | Protected main against its most recent successful nightly or manual main run |

## Profiles

The [shared verifier](../../dev/verify.py) validates mode and provenance. Products run full PR checks without loading the template's [planner](../../dev/template_checks.py). In the template the planner checks every entry in the local Git diff from event base to tested tree with rename detection disabled. All profiles check the revision, complete history, contributor commit range and checkout for secrets. A missing baseline, unexpected merge parents or failed comparison blocks the check. Main pushes stop after integrity verification. Keep every pushed range.

One PR runner combines all applicable checks, running shared work once. Every PR checks Markdown whitespace, local links and fragments, including links from untouched files. Template runs verify the exported guides and file inventory. Remote URLs are outside this check.

| Input | Additional checks |
| --- | --- |
| Approved Markdown including the root README, changelog and development guides | Docs only. A possible embed or overlap with the actual distribution disqualifies the shortcut. |
| Handwritten Go in a [known service package](../../dev/policy/service-tests.json) | Verify active source and test files, vet and lint touched packages, check formatting and inventory, build the module, run ordinary tests, import boundaries and named foundation processes. The list of mandatory tests remains independent of new filenames. |
| Shared local, web and peer code, production Go edits or concurrency-related service tests | Add module-wide race coverage and instrument the process suite. Shared code also exercises an exported consumer. |
| HTTP, Protobuf, service profiles and generated bindings | Check schema and generator ownership, repeat clean generation, compare against the base and exercise mixed versions. |
| Generator render, publication and boundary code or existing service templates | Add named adoption cases and independent API and worker exports. Exercise offline startup, a real request and worker termination without bootstrapping another complete repository. |
| Module inputs | Check locked sums, compatibility, race, the independent export, advisories and notices. Tool pins and installation changes receive full verification. |
| Mounted config or smoke test | Exercise local Linux image IDs for the selected command, its declared peers and consumers of a changed RPC provider. Check touched smoke packages with their build tag. |
| Compose only | Check every template command and a generated worker with the actual Compose model and runtime probes. |
| Dockerfile, ignore file or Bake | Build and scan every template command and a generated worker. Preserve the registry round trip, image identity, layer checks and runtime probes. Changes to base image declarations require full verification. |
| CI control logic, tooling, release inputs, exporter implementation, generated repositories, unknown changes, deletions, moves, modes and empty diffs | Full verification, including race, adoption, compatibility, complete isolated product bootstrap, security, images, evidence and rehearsal as applicable. |

The focused Go checks also run for schema, generator and dependency changes. Inactive service files fail selection. New services, peer changes, unlisted bindings, build directives and generated markers in handwritten packages force full verification. A PR can require several groups, for example `contracts+images+worker`. Only full verification creates a complete receipt.

### Docker checks

Pure packaging and mounted-input changes avoid a second native module build and the ordinary and foundation suites. Keep formatting, inventory and real container tests. The `runtime` path resolves local image IDs, checks platform, static executable and CA bundle, then runs the same container assertions as scanned verification. It produces no distribution receipt. A change to build inputs uses `images`. Combining mounted inputs with other executable changes also selects scans and the applicable Go checks.

For `worker` without `export`, generate a real worker after validating the exported guides. Generate the worker with Go and reuse the template's disposable builder. This step needs no goctl or Protobuf plugins. Scanned builds still install the audit tools. The isolated installation, API and worker checks remain mandatory for the combined export case and full verification. The [image driver](../../dev/images.sh) starts database preparation in parallel with a focused scanned build, then waits for success before the first scan.

Focused jobs can restore public BuildKit layers from protected main. Each platform and command has its own local cache index. Bake evaluates current build instructions and curated contexts on every run, even on a cache hit. The workflow never treats an image tag or cache key as proof of the executable. On a miss, build from the pinned base images. Only a successful protected main full run can publish a new cache. Full checks, independent adoption and candidates never import these layers. To recover from a suspect cache, delete the affected `docker-ci-v1-` entries and rerun. Disable the layer lookup and save steps together to stop reuse.

The cache carries its source revision. A focused batch can reuse that ancestor's commit time as `SOURCE_DATE_EPOCH` to avoid invalidating build steps on a configuration-only edit. Keep the revision label bound to the checkout under test. Missing indexes or unrelated history use a fresh build. Full verification and release candidates always use the tested commit's timestamp.

Read the reason, tested revision, phases and first failure in the job summary. Reproduce the selection with `just verify-change BASE_SHA` on a clean tested checkout after `mise install --locked`. The same lock supplies Lychee locally and in the workflow. Use `just pr BASE_SHA` for the complete build and release checks. No PR output can authorize a release.

## Background verification and recovery

After installation or lost run history, run **Repository** manually on protected main with a known, distinct ancestor SHA. A successful full run seeds the schedule. At 03:34 UTC the workflow checks the latest successful manual and scheduled runs on main using read-only Actions metadata. If the revision is unchanged it skips the full build. On Tuesday an unchanged revision still receives the source and advisory audit. A changed revision receives the full check, including fresh scans. A missing baseline or unrelated history requires another successful manual run with a reviewed baseline.

Inspect `out/reports/inputs.json`, `checks.json` and the applicable rehearsal for a complete run. Scanned reports expire after seven days on PRs and 30 days otherwise. Fast runs write a summary only. Rerun a failed attempt from its original revision. Investigate missed defects before preparing candidates and require a fresh successful full verification of the repair. For a selection defect, route PRs to full until corrected. Revert the workflow, driver and policy together to restore the prior gate.

### Full runs

PRs, scheduled checks, products, local verification and candidates use a single verification runner. A manual `parallel` request first checks the distribution on the exact revision without running checkout code. The template can overlap a second cold adoption runner. A product stays serial. The schedule uses one metadata job to select the base. An unchanged revision supplies no new full receipt. Tuesday's advisory-only result uses the `audit-` artifact prefix.

Only the scanned inputs and product receipt travel to the template runner. It requires the isolated job to complete successfully in this attempt before downloading that attempt's receipt. The wait is bounded to 40 minutes. A missing, failed, cancelled or skipped producer blocks the result. The receiver checks the repository, workflow, tested tree, comparison, policy, run, attempt and exact product targets before the [evidence verifier](../../dev/evidence.py) accepts the complete plan, tests, OCI graph and binary hashes. Rerun **all jobs** for a fresh attempt. Only template runs and explicit candidates rehearse transfer with temporary keys. A saved `checks.json` alone cannot establish successful rehearsal or upload.

Only successful serial full template checks on protected main can populate the template's public module downloads and Go build cache. OS, architecture, tool pins and module inputs select exact keys. The Go proxy verifies downloaded archives. Test suites still use `-count=1`. The isolated product and candidate workflows do not restore these caches. Never put credentials or private inputs there. Delete a suspect cache from Actions and rerun full verification. Check the restore and save steps for timing, cache sizes and hits.

Compare the timed subcommands in the logs and sum job intervals separately from elapsed workflow time. On a selection regression, route the affected inputs back to full. Use a serial manual run to diagnose parallel verification. Restore the workflow, driver, product and scanner policy together for a complete rollback.

## Merging several reviews

Prefer a [GitHub merge queue](https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/configuring-pull-request-merges/managing-a-merge-queue) on eligible organization repositories. On a personal repository keep strict checks enabled. From a trusted maintainer checkout with authenticated GitHub CLI, inspect `gh pr list --json number,headRefOid`. Pass only reviewed heads to the [local queue](../../dev/merge_queue.py) in the intended order.

```sh
python3 -I dev/merge_queue.py "$FIRST_NUMBER@$FIRST_SHA" "$SECOND_NUMBER@$SECOND_SHA"
```

This command updates and squash-merges live PRs. It only updates the next same-repository branch when behind main and checks the update's two parents. An unexpected head, conflict, failed required status or timeout stops the queue. Inspect GitHub before resuming with the remaining reviewed heads. Stop with Ctrl-C to leave pending PRs alone. Already submitted updates or merges may complete. Never run this command from a contributor checkout or a workflow.

## Hosting controls

After a verified hosted run, require `repository-required` from GitHub Actions on the protected default branch. Require an up-to-date branch or a merge queue. Retain owner review for workflow, tool, release and exception changes. Use an independent reviewer when the hosting team can supply one. Keep write tokens, private dependencies, persistent runners, production networks and deployment environments out of pull requests. Never execute fork code in a privileged `pull_request_target` or `workflow_run` job.

Review the [Renovate settings](../renovate.json) and explicitly enable the updater for your organization. Both Go cache keys include [the tool manifest](../../dev/tools/go.mod) and [sums](../../dev/tools/go.sum). Review the four tool directives and indirect x/net and OpenTelemetry updates alongside the runtime graph. Check custom image locks and CLI download hashes separately. Reproduce the clean installation and inspect the generation diff after a pin changes. Automation cannot install repository protection or authorize a release for a copied project.

## Candidate

The [manual candidate workflow](candidate.yml) accepts a service/command, a version and a distinct baseline on protected main. It reruns verification, signs and verifies a local rehearsal, and uploads a short-lived archive. It has read-only repository access. A release authority must independently authorize the tested digest and evidence before publication. No workflow deploys a service.
