# Repository verification

[Development](../../docs/development/README.md) · [Verification](../../tests/repository.md) · [Image contract](../../build/README.md) · [Release candidates](../../docs/operations/release.md)

## Required gate

The [repository workflow](ci.yml) runs one read-only `repository-required` job on every pull request, merge group and main push. There is no path filter or manually selected service matrix. The [same driver](../../dev/ci.sh) runs locally. No artifact from a pull request is ever promoted.

| Event | Tested commit | Baseline |
| --- | --- | --- |
| Pull request | GitHub merge SHA with both expected parents | Event base SHA. Keep the contributor head separately for history scans |
| Merge queue | Merge group head | Group base |
| Push to main | Event after SHA | Event before SHA |
| First push | Created ref at a real root commit | Explicit bootstrap with full history scan |
| Manual verification | Selected ref | Required full comparison SHA |
| Weekly audit | Current default branch | Source and history scan only, separate check name |

If a ref was recreated with history, a push was forced across histories or a base is unavailable, the gate rejects the comparison. Fetch the actual history and compare against a known ancestor. A replacement branch with no common history needs a maintainer decision about its baseline. A manual diagnostic run does not satisfy the PR check.

The job checks out full history without persisting credentials, installs pinned tools and runs the shared phases. The template checks isolated product creation as well as its own services. A generated product owns its own commands and compatibility decisions. It does not recursively test template distribution. The build downloads inputs and scanner databases on an ephemeral runner. No cross-run cache or external registry credentials are required.

Read `out/reports/inputs.json` for the base, head, commit, tree and attempt. `checks.json` captures named tests and completed phases through image verification. A separate signed `rehearsal.json` records the template transfer test. The status is successful only after all required phases, evidence scanning and upload. PR reports expire after seven days and push reports after 30 days. Inspect the failed phase on an unsuccessful run. A cancelled runner may have no report. For a retry, rerun the entire job on the original commit. A newer merge revision needs a fresh result.

Both template and product runs check the complete plan, phase order, test records, OCI graph and binary hashes with the [evidence verifier](../../dev/evidence.py). Only template runs and explicit candidates rehearse transfer with temporary keys. A saved `checks.json` alone cannot establish that the rehearsal or upload succeeded.

## Hosting controls

After a verified hosted run, require `repository-required` from GitHub Actions on the protected default branch. Require an up-to-date branch or a merge queue. Retain owner review for workflow, tool, release and exception changes. Use an independent reviewer when the hosting team can supply one. Keep write tokens, private dependencies, persistent runners, production networks and deployment environments out of pull requests. Never execute fork code in a privileged `pull_request_target` or `workflow_run` job.

Review the [Renovate settings](../renovate.json) and explicitly enable the updater for your organization. Review tool input files, custom image locks and CLI download hashes separately. Reproduce the clean installation and inspect the generation diff after a pin changes. Automation cannot install repository protection or authorize a release for a copied project.

## Candidate

The [manual candidate workflow](candidate.yml) accepts a service/command, a version and a distinct baseline on protected main. It reruns verification, signs and verifies a local rehearsal, and uploads a short-lived archive. It has read-only repository access. A release authority must independently authorize the tested digest and evidence before publication. No workflow deploys a service.
