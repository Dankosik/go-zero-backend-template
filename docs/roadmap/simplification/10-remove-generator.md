# S10 — Remove the custom generator and its remaining dependencies

[Stage and dependencies](../../roadmap.md#simplify-the-existing-template) · [Source ownership](../../decisions/003-distribution.md) · [Verification](../../../tests/README.md#test-ownership)

**Goal.** After deletion an agent can take, change, test and build a backend with ordinary Go and standard contract tools. No custom project, service or worker generation remains.

## Current checks

Inspect `just --list`, `just list-targets --json` and the tracked callers in tooling, workflows, scripts, tests and docs. Repeat [independent source adoption](01-source-adoption.md) on the combined revision. The [binding tools](../../../dev/README.md) own only contract-derived code.

[Original task and baseline](https://github.com/Dankosik/go-zero-backend-template/blob/3beb9adac128105c42d15b5507f4b24c1a3def1a/docs/roadmap/simplification/10-remove-generator.md)

## Acceptance

1. From a clean tree, inspect tracked callers of the old commands, paths and metadata, including dotfiles, CI, Docker inputs and test fixtures. Explain any surviving reference by an active requirement. Missing metadata must not cause the command or test inventory to become silently empty.
2. Repeat [S01](01-source-adoption.md) from scratch with a different module name. Disconnect the original checkout. Build, run the request and its negative control, edit the logic, regenerate contract outputs with standard tools and verify the edit survives.
3. Exercise the retained native, image and integration paths, including worker recovery, peer loss and a real database write. Validate local links and the selected PR checks. Show the resulting commands, observed outcomes and any unverified environment.
4. Keep the deletion reviewable. If a surviving behavior breaks, repair the missing owner or revert the coupled removal. Do not add a fallback to the retired implementation.

[S11](11-recovery-scope.md) and [S12](12-backend-handoff.md) close the separate recovery and handoff decisions.
