# Repository verification

[Development](../../docs/development/README.md) · [Verification](../../tests/repository.md) · [Image contract](../../build/README.md) · [Release candidates](../../docs/operations/release.md)

## Required gate

The [repository workflow](ci.yml) runs `repository-required` on pull requests into main, merge groups and main pushes. Opening, reopening or pushing to a PR starts verification. Metadata edits do not create a run. Skipping jobs on an edit can leave GitHub waiting for a required status even after the original run passes.

PRs targeting other branches run the same checks as `branch-verification`. After changing the base to main, reopen the PR or push the updated branch to request verification against main. Keep the required status strict. The [same driver](../../dev/ci.sh) runs locally. No artifact from a pull request is ever promoted.

| Event | Tested commit | Baseline |
| --- | --- | --- |
| Pull request | GitHub merge SHA with both expected parents | Event base SHA. Keep the contributor head separately for history scans |
| Merge queue | Merge group head | Group base |
| Push to main | Event after SHA | Event before SHA |
| First push | Created ref at a real root commit | Explicit bootstrap with full history scan |
| Manual verification | Selected ref | Required full comparison SHA |
| Weekly audit | Current default branch | Source and history scan only, separate check name |

If a ref was recreated with history, a push was forced across histories or a base is unavailable, the gate rejects the comparison. Fetch the actual history and compare against a known ancestor. A replacement branch with no common history needs a maintainer decision about its baseline. A manual diagnostic run does not satisfy the PR check.

Three read-only jobs check out full history without persisting credentials. They run concurrently on separate ephemeral runners.

* `documentation` checks history and the checkout for secrets, changed Markdown for whitespace errors and local links including fragments with checksum-pinned Lychee. The two document templates resolve from the root of a fresh export. Remote URLs are outside this check. A fast result gives early feedback. Markdown can be a distribution input, so it cannot exempt a revision from the complete gate.
* `source` builds the native targets, checks regeneration, runs the ordinary, race and applicable tagged suites and verifies compatibility.
* `product` checks clean API and worker adoption with isolated caches. A generated product records its own mode without recursively exporting the template.

The required job rejects a failed or skipped matrix. It downloads only the scanned, one-day source and product reports from this run and attempt, compares both input records with the checkout and rechecks the plan. It builds the Linux executables, scans dependencies and images, tests the containers and verifies coverage and the signed rehearsal where applicable. Local runs and offline candidates keep the single-machine path.

Only a successful verification on protected main can populate the template's public Go download cache. OS, architecture, tool pins and module files select the key. An exact hit supplies a file proxy to Go, which still checks modules and rebuilds tools. No installed binaries, build results, scanner databases, adoption inputs or candidate files are restored. Generated projects start without this cache. Delete a suspect cache from Actions and rerun all jobs.

Read `out/reports/inputs.json` for the base, head, commit, tree and attempt. `checks.json` captures named tests and completed phases through image verification. A separate signed `rehearsal.json` records the template transfer test. The status is successful only after all required phases, evidence scanning and upload. PR reports expire after seven days and push reports after 30 days. Inspect the failed phase on an unsuccessful run. A cancelled runner may have no report. For a retry, **rerun all jobs** on the original commit. An individual retry cannot use evidence from another attempt. A newer merge revision needs a fresh result.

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
