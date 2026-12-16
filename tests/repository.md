# Repository acceptance

Run the [developer checks](../docs/development/README.md) on a clean checkout. [Foundation](foundation.md) records the earlier local validation. The repository gate adds the following requirements.

| Question | Positive observation | Failure that must remain visible |
| --- | --- | --- |
| What did Go build? | `just list-targets --json` and named files under `out/bin` and `out/linux`. Both tools and all processes link | Missing profile, hidden or disabled command, missing function main, nested module, case drift, wrong peer, shared output name or an embedded credential |
| Is the distribution independent? | `just verify-product` exports a new module with a single HTTP operation, its own workflow and tool inputs, then a separate worker product | Source checkout, global tool, workspace, local replacement, reference path, service identity or missing dotfile required by the product |
| Can a user edit it? | `TestAdopt` restores missing bindings and extends HTTP and RPC after an edit | Overwriting customized logic, partially applied conflicts, missing secondary role or a worker that never ticks |
| Are contracts still usable? | [Compatibility](compatibility/README.md) checks Buf FILE and mixed process pairs with an additive successor | Last schema removed, unknown source, invalid field evolution, broken operation or rollback |
| Is the image real? | [Image tests](../deploy/README.md) pull by manifest and use the actual executable and its health and business protocols | Wrong identity, root process, replaced binary, missing configuration, stale readiness, failed drain, killed worker or orphaned test resources |
| Is the scan complete? | The [security policy](../SECURITY.md) records tool versions, inventory, sources, database age and accepted risk | Missing or stale database, unparsed result, hidden finding, stale exception or secret in history or evidence |
| Can another machine verify it? | [Candidate verification](../docs/operations/release.md) checks the stored graph and restores it through two local registries | New build in place of saved content, wrong key, changed manifest, conflicting version, corrupt checksum or missing target |

## Reproduce a failure

Identify the tested commit, base, run and attempt from the CI report. Use a disposable checkout of that commit, including the original merge commit for a PR. Verify both parents before repeating the comparison. An unavailable merge ref cannot be reconstructed by checking out the contributor head alone.

Run `just verify-source BASE_SHA` for the source and contract stages. Use `just audit-tools` before the stand-alone `just security` and `just verify-images` commands. Use `just smoke S/C` for interactive debugging of one group. For the entire gate use `just pr BASE_SHA`. Each separate run creates a new report. A successful focused check cannot fill in a failed full run.

On GitHub, inspect the [selected profile](../.github/workflows/README.md#profiles) and failed phase. Run `just verify-change BASE_SHA` with Lychee 0.24.2 on the tested checkout. A docs check must reject a broken fragment. An editable logic change must run ordinary and named process tests and reject a cross-service import. Combine prose with a workflow or exported asset edit and require full verification. Check a deletion, mode change and empty diff. Missing history must fail before selection. Check that the generated project can run the same workflow using only its own inputs.

Changing `TestPaidQuote` to an unrecognized name must fail with a missing case. A lookalike handler under a different service, a new unlisted test file, an ignored file name and build directives must select full. Review the [service cases](../dev/policy/service-tests.json) with service moves and test renames. The documentation step checks its allowed paths against the actual exported inventory.

Track time from run creation to completion and to the first failing step by profile. Report queue delay separately. For runner consumption sum actual job intervals, including cancelled work and branch refreshes. Compare equivalent diffs and record cache hits. Count pending and cancelled attempts alongside completed samples. Review the first 20 completed revisions per profile and any failure first exposed by full verification.

The attempt lock is `out/.checking`. On abrupt interruption, confirm there is no active driver before removing this empty directory. Inspect [container recovery](../deploy/README.md#recovery) before restarting on a persistent host. Previous outputs are moved under `out/previous.*`. Preserve any candidate needed for recovery before deleting your own old runs.

## Evidence boundaries

The [Stage 2 build comparison](repository-build.md) separates warm export timings, real runtime behavior and the independent product check.

The 16 December 2026 development runs exercised a clean module with three services and two repository tools, the independent API product, loopback RPC recovery, termination with active work and a separate worker. The local Docker host was macOS arm64 with Linux amd64 emulation. The executable hashes extracted from the three template images matched the separately linked Linux binaries. Renaming the container test caused the harness to reject the empty selection. A missing service profile, a command disabled by build constraints and a private embedded asset each failed their own check. The [PR and main checks](https://github.com/Dankosik/go-zero-backend-template/actions/workflows/ci.yml) report hosted results per revision.

A status on a merge commit covers that tree. A main push is checked again after a squash merge. Local Docker Desktop or OrbStack runs can exercise the same workflow under emulation. Native Linux amd64 and actual branch protection must be checked on the hosting platform. A copied project needs its own hosted configuration. The adjacent-version tests use fixtures. Durable state, deployments, real signing authority and recovery against live providers have no coverage here.
