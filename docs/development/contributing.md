# Contributing to the template

[Product principles](../../AGENTS.md#product-principles) · [Developer workflow](README.md) · [Verification plan](../../tests/README.md)

## Branches and parallel agents

### Start from an explicit base

Check the repository root, `git status -sb` and `git worktree list`. Reuse your assigned task checkout. For a new branch, run `git fetch origin main` and start from `origin/main` or the explicit integration commit assigned by the coordinator. If the session started in another checkout, read `AGENTS.md` in the task tree and check its [product vision](../vision.md) before relying on earlier guidance.

Give each concurrent writer a separate branch and checkout. Prefer independent clones to avoid shared Git locks. After a local clone, point `origin` back to the server and fetch again inside the clone. For a linked worktree, use `git worktree add --no-track -b codex/<task> <sibling-path> <base>`. Isolate ports, Compose projects and test databases. Read-only agents can share a checkout. When sibling worktrees share the exact same `go.mod`, `dev/tools/go.mod`, `dev/tools/go.sum` and `dev/tools.sh`, set `TOOLS_BIN` to an already populated `.tools/bin` directory instead of rebuilding tools in every checkout.

### Coordinate changes

* Give each writer the base SHA, branch, checkout path and files they own. Give each shared contract, generated binding, migration or module file one owner. Integrate prerequisites first. Resolve overlapping assignments before editing.
* Keep parallel feature PRs in a wave out of shared index and status files (`docs/roadmap.md`, `README.md`, `examples/README.md`) so independent branches merge without conflict-driven CI reruns. Update shared summaries in one small Markdown-only follow-up PR after the wave lands.
* Only the branch owner syncs it. Stage only your changes. Save work in progress in local commits. Never use `git stash` across linked worktrees because they share the stash. Leave other sessions’ changes untouched.
* Before final validation, PR creation and merge, run `git fetch origin main` and `git rev-list --left-right --count origin/main...HEAD`. Inspect changed paths on both sides for overlap. Rebase an outdated private branch onto its agreed base before first push. On a shared or published branch, merge the base when changes overlap and preserve published history. Leave unrelated drift alone on open PRs.

### Integrate and clean up

Writers hand back the commit SHA, changed paths, checks and gaps. The coordinator integrates related commits one at a time and reruns affected checks on the combined tree. Resolve conflicts in source contracts and regenerate affected bindings. [Independent PRs](../../.github/workflows/README.md#merging-several-reviews) may proceed in parallel.

When publication is authorized, use `git push origin HEAD:refs/heads/<branch>` without `-u`. For an authorized merge, prefer `gh pr merge --auto --squash` so GitHub merges as soon as `repository-required` passes, then verify the intended PR revision landed. Run targeted local integration tests for the touched surface and let post-merge `Integration` cover the full sharded suite on `main` unless a change alters shared platform packages or test harnesses. Only the coordinator updates a clean local `main` after fetching, using `git merge --ff-only origin/main`. From outside the task checkout, retire only your own clean, idle workspace and merged branch with the tool that created them.

## Implementation and verification

Before changing a module, review the [project status](../../README.md), [ownership rules](../architecture/README.md) and [roadmap](../roadmap.md). Check available commands and implementation before claiming support. For messaging changes, start with the [Messaging guide](../architecture/messaging/README.md) for transaction boundaries, failure cases and recovery responsibilities.

### Design and review for reuse

* **Start at the call site.** Trace one user action through the service. Identify the product decision, the technical guarantee and what the caller can do after a failure. Compare the proposed change with direct use of the native API.
* **Check the next caller.** Trace the same failure through both callers. If one fix belongs in both, look for a native or library solution first. Put any remaining shared mechanism in a cohesive package under `internal/platform`. Create a package when that keeps responsibilities or dependencies separate. Keep different business outcomes and failure policies local.
* **Check the cost of reuse.** Weigh the work saved across callers against the dependencies, tests and maintenance a package adds. A fixed caller count or package limit cannot settle that trade-off. If a useful extraction changes a [copy recipe](README.md#use-a-pattern-in-a-product), update the recipe and affected adoption checks. Keep process boundaries intact. A recovery command, for example, can share a logging policy without taking on server signal handling.
* **Make the adoption path visible.** Link from the relevant guide to the implementation, an example of its use and the check that exercises it. Identify what to copy, configure or supply and what belongs only to the test harness. Reuse an existing integration test when it already demonstrates the failure and recovery.
* **Review the result against the goal.** Show what the next agent can take unchanged and explain any remaining technical work. If the checklist passes but a caller still has to rebuild the mechanism, flag the gap. Challenge outdated requirements with evidence and propose out-of-scope changes separately.

### Change and verify the implementation

* Prefer go-zero conventions and supported extension points. Document the missing guarantee before duplicating a framework feature. Keep reusable integration policy separate from service-owned business decisions.
* Use names and tests to express invariants. Keep rationale in documentation. Avoid comments in handwritten Go and tests. Preserve tool directives.
* Preserve editable service files and migration history. Never edit generated files by hand. Review changes against the contract source and test [clean regeneration](../../dev/README.md#file-ownership).
* Test changed behavior at the layer that can observe the effect. Use the [verification plan](../../tests/README.md) and [repository checks](README.md#verify-a-change). Report any gaps.
* Update the owning document and [decision records](../decisions/README.md) when a contract, default or recovery procedure changes. Update roadmap status only with implementation evidence.
