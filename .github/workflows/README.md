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

The [planner](../../dev/verify.py) checks every entry in the local Git diff from event base to tested tree with rename detection disabled. All profiles check the revision, complete history, contributor commit range and checkout for secrets. A missing baseline, unexpected merge parents or failed comparison blocks the check. Main pushes stop after integrity verification. Keep every pushed range.

One PR runner combines applicable checks. Plan before installing tools. Prose and integrity need only locked Gitleaks and jq from mise. Markdown changes check local links and fragments across the repository, including links from untouched files. Export, worker and full checks also verify the exported guides and inventory. Keep formatting local with `just fmt`. Full verification still checks Go formatting and broad lint.

| Input | Additional checks |
| --- | --- |
| Adoption fixture migration SQL alone or with approved prose | Check the immutable SQL prefix against the actual base, lint migrations and run the entire named [data suite](../../tests/data.md), including real upgrades and recovery. No unrelated distribution rehearsal. |
| Other data and build inputs | Full verification takes precedence, including mixed executable changes and removal of the final data section from a command's YAML. This covers service SQL, selected adapters, configuration, shared web and local code, module files, generator, API templates and build inputs. |
| Approved Markdown including the root README, changelog and development guides | Check links without bootstrapping a consumer. A possible embed forces full. Changes to the allowlist or exporter require full checks of distribution overlap. |
| Handwritten Go in a [known service package](../../dev/policy/service-tests.json) | Verify active files and inventory, vet and lint touched packages, run ordinary tests and import boundaries. Only test-only changes without concurrency signals can omit the separate build and process suite. Mandatory names remain independent of new filenames. |
| Shared peer code, production Go edits or concurrency-related service tests outside the data paths | Add module-wide race coverage and instrument the process suite. Shared code also exercises an exported consumer. |
| HTTP, Protobuf, service profiles and generated bindings | Check schema and generator ownership, repeat clean generation, compare against the base and exercise mixed versions. |
| Existing service templates outside the data paths | Add named adoption cases and independent API and worker exports. Exercise offline startup, a real request and worker termination without bootstrapping another complete repository. |
| Module inputs | Full checks include locked sums, compatibility, race, the independent export, advisories and notices. Tool pins and installation changes receive full verification. |
| Stateless mounted config or smoke test | Exercise local Linux image IDs for the selected command, its declared peers and consumers of a changed RPC provider. Check touched smoke packages with their build tag. |
| Compose only | Check every template command and a generated worker with the actual Compose model and runtime probes. |
| Dockerfile, ignore file or Bake | Full checks include the data image, every template command and a generated worker. Preserve the registry round trip, image identity, layer checks and runtime probes. |
| CI control logic, tooling, release inputs, exporter implementation, generated repositories, unknown changes, deletions, moves, modes and empty diffs | Full verification, including race, adoption, compatibility, complete isolated product bootstrap, security, images, evidence and rehearsal as applicable. |

The focused Go checks also run for schema, generator and dependency changes. Inactive service files fail selection. New services, peer changes, unlisted bindings, build directives and generated markers in handwritten packages force full verification. A PR can require several groups, for example `contracts+images+worker`. Only full verification creates a complete receipt.

### Docker checks

Stateless mounted inputs and Compose avoid a second native module build and the ordinary and foundation suites. Keep inventory and real container tests. The `runtime` path resolves local image IDs, checks platform, static executable and CA bundle, then runs the same container assertions as scanned verification. It produces no distribution receipt. Shared build inputs require full verification. Combining mounted inputs with other executable changes also selects scans and the applicable Go checks.

For `worker` without `export`, generate a real worker after validating the exported guides. Use the runner's locked tools in this fresh checkout and the same disposable builder as the template. The isolated installation, API and worker checks remain mandatory for the combined export case and full verification. The [image driver](../../dev/images.sh) starts database preparation in parallel with a focused scanned build, then waits for success before the first scan.

Focused jobs can restore public BuildKit layers from protected main. Each platform and command has its own local cache index. Bake evaluates current build instructions and curated contexts on every run, even on a cache hit. The workflow never treats an image tag or cache key as proof of the executable. On a miss, build from the pinned base images. Only a successful protected main full run can publish a new cache. Full checks, independent adoption and candidates never import these layers. To recover from a suspect cache, delete the affected `docker-ci-v1-` entries and rerun. Disable the layer lookup and save steps together to stop reuse.

The cache carries its source revision. A focused batch can reuse that ancestor's commit time as `SOURCE_DATE_EPOCH` to avoid invalidating build steps on a configuration-only edit. Keep the revision label bound to the checkout under test. Missing indexes or unrelated history use a fresh build. Full verification and release candidates always use the tested commit's timestamp.

Read the reason, tested revision, phases and first failure in the job summary. Reproduce the selection with `just verify-change BASE_SHA` on a clean tested checkout with Lychee 0.24.2. Use `just pr BASE_SHA` for the complete build and release checks. No PR output can authorize a release.

## Background verification and recovery

Each push keeps its integrity check. Main health has one running check and one pending slot. A newer pending run replaces the older pending one. The next check compares the entire range since the last successful health run so a later documentation push covers preceding code changes. A prose-only range skips compilation. Without an available ancestor, build the whole module and run all named ordinary tests. Health cannot advance the nightly baseline or produce a release receipt.

On a cache miss the next successful build and ordinary test run on protected main saves `go-plain-v1-`. Only main health and the exact `service` profile restore this smaller compiler cache. It excludes the separate race, tool installation and image phases. A miss builds from source. PRs never publish the cache. To recover, delete the affected key and rerun main health on a revision that needs a build, or let the next code push repopulate it.

On a regression stop normal integration and candidate preparation. Reproduce the failing range and restore full selection if a focused check missed the defect. Revert the affected change or submit a repair through the strict PR check. Preserve applied SQL and repair it with a later migration. Verify the repaired tip in full before resuming.

After installation or lost run history, run **Repository** manually on protected main with a known, distinct ancestor SHA. A successful full run seeds the schedule. At 03:34 UTC the workflow checks the latest successful manual and scheduled runs on main using read-only Actions metadata. If the revision is unchanged it skips the full build. On Tuesday an unchanged revision still receives the source and advisory audit. A changed revision receives the full check, including fresh scans. A missing baseline or unrelated history requires another successful manual run with a reviewed baseline.

Inspect `out/reports/inputs.json`, `checks.json` and the applicable rehearsal for a complete run. Scanned reports expire after seven days on PRs and 30 days otherwise. Fast runs write a summary only. Rerun a failed attempt from its original revision. Investigate missed defects before preparing candidates and require a fresh successful full verification of the repair. For a selection defect, route PRs to full until corrected. Revert the workflow, driver and policy together to restore the prior gate.

### Full runs

The contract check compares the owner SQL sequence and modes against the base. The [migration policy](../../dev/migrations.py) verifies the Squawk binary and lints the Up statements with the configured session timeouts, PostgreSQL version and transaction mode. The full template run exercises real DDL, contention, recovery and a populated upgrade. An application digest and the corresponding schema package must agree before the verifier accepts their handoff. The [policy controls](../../tests/integration/policy_test.go) require the correct selection and reject missing tests, skips and unavailable mandatory infrastructure. A full run checks the Linux migration binary and its license notices when the tool is installed. The data image probe verifies the packaged manifest digest before running its job.

PRs, local verification and candidates keep one machine. Scheduled full runs and manual runs with `parallel` enabled overlap the template build with a separate cold adoption runner. Only the scanned input record and product receipt travel to the template runner. The receiver checks the tested tree, comparison, policy, workflow, run and attempt before the [evidence verifier](../../dev/evidence.py) accepts the complete plan, tests, OCI graph and binary hashes. Missing or stale evidence fails the run. Rerun **all jobs** for a fresh attempt. Generated products do not recursively export the template. Only template runs and explicit candidates rehearse transfer with temporary keys. A saved `checks.json` alone cannot establish successful rehearsal or upload.

Only successful full checks on protected main can populate the template's public module downloads and the `go-build-v1-` compiler cache for broader profiles. OS, architecture, tool pins and module inputs select exact keys. The Go proxy verifies downloaded archives. Test suites still use `-count=1`. The isolated product and candidate workflows do not restore these caches. Never put credentials or private inputs there. Delete a suspect cache from Actions and rerun full verification. Check the restore and save steps for timing, cache sizes and hits.

Compare the timed subcommands in the logs and sum job intervals separately from elapsed workflow time. On a selection regression, route the affected inputs back to full. Use a serial manual run to diagnose parallel verification, or switch the schedule to the serial matrix entry. Restore the workflow, driver, product and scanner policy together for a complete rollback.

## Merging several reviews

Prefer a [GitHub merge queue](https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/configuring-pull-request-merges/managing-a-merge-queue) on eligible organization repositories. On a personal repository keep strict checks enabled. Use one maintainer to integrate work. Agents push substantive revisions and leave base refreshes to that maintainer. From a trusted checkout inspect `gh pr list --json number,headRefOid`. Pass only independently mergeable, reviewed heads to the [local queue](../../dev/merge_queue.py) in priority order.

```sh
python3 -I dev/merge_queue.py "$FIRST_NUMBER@$FIRST_SHA" "$SECOND_NUMBER@$SECOND_SHA"
```

This command updates and squash-merges live PRs. It prefers current green heads and refreshes one stale branch at a time against the live main ref. It verifies both update parents and pins the expected head on each write. Conflicts, missing approvals, failed checks and unexpected revisions are set aside. Other independent heads continue. The command exits unsuccessfully if any were set aside. A failed main check, timeout or ambiguous write stops the queue. Inspect the actual branch, PR and checks before resuming. Ctrl-C leaves unsubmitted work alone. Already submitted writes may complete. Never run this command from a contributor checkout or a workflow.

Keep dependent changes out of that list. When they share a rollback unit, review the constituent commits and submit their combined tip as one PR against current main. Review conflict resolutions and check the whole diff. Otherwise land prerequisites first. Never wait for unrelated PRs to fill a batch.

## Hosting controls

After a verified hosted run, require `repository-required` from GitHub Actions on the protected default branch. Require an up-to-date branch or a merge queue. Retain owner review for workflow, tool, release and exception changes. Use an independent reviewer when the hosting team can supply one. Keep write tokens, private dependencies, persistent runners, production networks and deployment environments out of pull requests. Never execute fork code in a privileged `pull_request_target` or `workflow_run` job.

Review the [Renovate settings](../renovate.json) and explicitly enable the updater for your organization. Review tool input files, custom image locks and CLI download hashes separately. Reproduce the clean installation and inspect the generation diff after a pin changes. Automation cannot install repository protection or authorize a release for a copied project.

## Candidate

The [manual candidate workflow](candidate.yml) accepts a service/command, a version and a distinct baseline on protected main. It reruns verification, signs and verifies a local rehearsal, and uploads a short-lived archive. It has read-only repository access. A release authority must independently authorize the tested digest and evidence before publication. No workflow deploys a service.
