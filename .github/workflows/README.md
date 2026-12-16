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

The [planner](../../dev/verify.py) compares the event base to the tested tree with rename detection disabled. All profiles check the revision, complete history, contributor commit range and checkout for secrets. A missing baseline, unexpected merge parents or failed comparison blocks the check. Main pushes stop after integrity verification. A squash creates a separate revision. Keep every pushed range.

* **Docs** covers ordinary Markdown additions and edits in selected catalogs, research articles, decisions, technology notes and module README files. Check changed Markdown whitespace, tracked local links and fragments, and the two exported guides in a fresh project. Remote URLs are outside the check.
* **Service** adds formatting, command inventory, module tests, import boundaries and the named foundation process cases without race instrumentation. The [service policy](../../dev/policy/service-tests.json) lists editable sources and required ordinary tests. Matching `_test.go` files also qualify. New source paths require full verification until reviewed. Edits to approved prose can accompany them.
* **Full** covers other changes, including deleted or moved files, modes, unknown paths, empty diffs, generated code, profiles, shared modules, schemas, workflows and distribution inputs. Run source, regeneration, race, compatibility, cold product adoption, security, images and the transfer rehearsal as applicable on one runner. The product receives full PR verification without recursively creating another product.

A passing PR covers its selected profile. See the run summary for the reason, tested revision, phases and first failure. Reproduce the selection with `just verify-change BASE_SHA` on a clean tested checkout. The command needs Lychee 0.24.2. Use `just pr BASE_SHA` for the complete build and release checks. No PR output can authorize a release.

## Background verification and recovery

After installation or lost run history, run **Repository** manually on protected main with a known, distinct ancestor SHA. A successful full run seeds the schedule. At 03:34 UTC the workflow checks the latest successful manual and scheduled runs on main using read-only Actions metadata. If the revision is unchanged it skips the full build. On Tuesday an unchanged revision still receives the source and advisory audit. A changed revision receives the full check, including fresh scans. A missing baseline or unrelated history requires another successful manual run with a reviewed baseline.

Inspect `out/reports/inputs.json`, `checks.json` and the applicable rehearsal for a complete run. Scanned reports expire after seven days on PRs and 30 days otherwise. Fast runs write a summary only. Rerun a failed attempt from its original revision. Investigate missed defects before preparing candidates and require a fresh successful full verification of the repair. For a selection defect, route PRs to full until corrected. Revert the workflow, driver and policy together to restore the prior gate.

Only successful full checks on protected main can populate the template's public module download cache. Exact keys include OS, architecture, tool pins and module inputs. Go checks the cached archives through its proxy protocol. Installed binaries, build outputs, advisory databases and candidate data stay outside the cache. Adoption runs cold and generated products start without this cache. Delete a suspect cache from Actions and rerun full verification.

Both template and product runs check the complete plan, phase order, test records, OCI graph and binary hashes with the [evidence verifier](../../dev/evidence.py). Only template runs and explicit candidates rehearse transfer with temporary keys. A saved `checks.json` alone cannot establish that the rehearsal or upload succeeded.

## Merging several reviews

Prefer a [GitHub merge queue](https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/configuring-pull-request-merges/managing-a-merge-queue) on eligible organization repositories. On a personal repository keep strict checks enabled. From a trusted maintainer checkout with authenticated GitHub CLI, inspect `gh pr list --json number,headRefOid`. Pass only reviewed heads to the [local queue](../../dev/merge_queue.py) in the intended order.

```sh
python3 -I dev/merge_queue.py "$FIRST_NUMBER@$FIRST_SHA" "$SECOND_NUMBER@$SECOND_SHA"
```

This command updates and squash-merges live PRs. It only updates the next same-repository branch when behind main and checks the update's two parents. An unexpected head, conflict, failed required status or timeout stops the queue. Inspect GitHub before resuming with the remaining reviewed heads. Stop with Ctrl-C to leave pending PRs alone. Already submitted updates or merges may complete. Never run this command from a contributor checkout or a workflow.

## Hosting controls

After a verified hosted run, require `repository-required` from GitHub Actions on the protected default branch. Require an up-to-date branch or a merge queue. Retain owner review for workflow, tool, release and exception changes. Use an independent reviewer when the hosting team can supply one. Keep write tokens, private dependencies, persistent runners, production networks and deployment environments out of pull requests. Never execute fork code in a privileged `pull_request_target` or `workflow_run` job.

Review the [Renovate settings](../renovate.json) and explicitly enable the updater for your organization. Review tool input files, custom image locks and CLI download hashes separately. Reproduce the clean installation and inspect the generation diff after a pin changes. Automation cannot install repository protection or authorize a release for a copied project.

## Candidate

The [manual candidate workflow](candidate.yml) accepts a service/command, a version and a distinct baseline on protected main. It reruns verification, signs and verifies a local rehearsal, and uploads a short-lived archive. It has read-only repository access. A release authority must independently authorize the tested digest and evidence before publication. No workflow deploys a service.
